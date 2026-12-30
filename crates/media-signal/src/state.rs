//! Materialized `CallStateStore` with atomic multi-chunk commit semantics.

use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;

use crate::proto::{
    CallState, CodecId, InboundTrack, InboundTracks, ParticipantMetadata, Track, TrackType,
    MAX_LAYERS_PER_TRACK, MAX_TRACKS_PER_LIST,
};
use crate::SignalError;

/// Maximum buffered pending chunks for a single multi-chunk `CallState` sequence.
pub const MAX_PENDING_CHUNKS: usize = 256;
/// Maximum estimated decoded memory held across a single multi-chunk sequence.
pub const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;
/// Maximum tracked participants in a single `CallStateStore`.
pub const MAX_TRACKED_PARTICIPANTS: usize = 10_000;
/// Maximum tracked downlink receiver slots in a single `CallStateStore`.
pub const MAX_TRACKED_RECEIVERS: usize = 1024;

/// Validate mandatory `Attached` identity, epoch, and non-zero participant ID.
pub fn validate_attached(att: &crate::proto::Attached) -> Result<(), SignalError> {
    if att.session_id.is_empty() {
        return Err(SignalError::Invalid("empty attached session_id"));
    }
    if att.epoch == 0 {
        return Err(SignalError::Invalid("zero attached epoch"));
    }
    if att.self_participant_id == 0 {
        return Err(SignalError::Invalid("invalid self_participant_id"));
    }
    Ok(())
}

/// Estimate decoded heap bytes held by one `CallState` chunk.
pub fn estimate_call_state_bytes(cs: &CallState) -> usize {
    let mut bytes = core::mem::size_of::<CallState>();
    bytes = bytes.saturating_add(
        cs.pins
            .as_ref()
            .map_or(0, |p| p.participant_ids.len() * core::mem::size_of::<u32>()),
    );
    bytes = bytes.saturating_add(cs.removed_participant_ids.len() * core::mem::size_of::<u32>());
    for p in &cs.participants {
        bytes = bytes
            .saturating_add(core::mem::size_of::<crate::proto::Participant>())
            .saturating_add(p.user_id.len())
            .saturating_add(p.session_id.len());
        if let Some(tl) = &p.tracks {
            for tr in &tl.tracks {
                bytes = bytes.saturating_add(core::mem::size_of::<Track>());
                for e in &tr.encodings {
                    bytes = bytes
                        .saturating_add(core::mem::size_of::<crate::proto::Encoding>())
                        .saturating_add(e.fmtp.len());
                }
                for l in &tr.layers {
                    bytes = bytes
                        .saturating_add(core::mem::size_of::<crate::proto::Layer>())
                        .saturating_add(l.rid.len());
                }
            }
        }
        if let Some(md) = &p.metadata {
            bytes = bytes
                .saturating_add(md.name.len())
                .saturating_add(md.image.len())
                .saturating_add(md.custom.len());
            for r in &md.roles {
                bytes = bytes
                    .saturating_add(core::mem::size_of::<String>())
                    .saturating_add(r.len());
            }
        }
    }
    bytes
}

/// Participant, track, and optional receiver slot or layer bound to an inbound
/// RTP or RTX SSRC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrackRoute {
    pub participant_id: u32,
    pub track_id: u32,
    pub receiver_id: u32,
    pub layer_index: u32,
    pub is_rtx: bool,
}

/// Zero-allocation resolved inbound media route including negotiated track type,
/// codec, and RTP payload classification (primary / RTX / RED).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResolvedMediaRoute {
    pub participant_id: u32,
    pub track_id: u32,
    pub receiver_id: u32,
    pub layer_index: u32,
    pub is_rtx: bool,
    pub is_red: bool,
    pub track_type: TrackType,
    pub codec: CodecId,
    pub payload_type: u8,
}

/// Immutable materialized participant entry inside a [`CallSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParticipantView {
    pub participant_id: u32,
    pub backstage: bool,
    pub user_id: String,
    pub session_id: String,
    pub tracks: Option<Vec<Track>>,
    pub metadata: Option<ParticipantMetadata>,
}

/// Immutable materialized view of the call state.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CallSnapshot {
    pub epoch: u32,
    pub version: u32,
    pub truncated: bool,
    pub total: u32,
    pub anonymous: u32,
    pub pins: Vec<u32>,
    /// Shared copy-on-write participant records; cloning a snapshot only bumps `Arc` refcounts.
    pub participants: Vec<Arc<ParticipantView>>,
}

/// Incremental `O(delta)` change set emitted when a `CallState` snapshot or delta commits.
/// Untouched participants are not copied; `upserted` holds shared `Arc<ParticipantView>` pointers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StateDelta {
    pub epoch: u32,
    pub version: u32,
    pub is_snapshot: bool,
    pub truncated: bool,
    pub total: u32,
    pub anonymous: u32,
    pub pins_changed: bool,
    pub pins: Vec<u32>,
    pub upserted: Vec<Arc<ParticipantView>>,
    pub removed: Vec<u32>,
}

/// Outcome classification returned inside [`ApplyResult`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ApplyOutcome {
    #[default]
    Incomplete,
    Committed,
    ResyncNeeded,
}

/// Result returned by [`CallStateStore::apply`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApplyResult {
    pub committed: bool,
    pub epoch_changed: bool,
    pub outcome: ApplyOutcome,
}

impl ApplyResult {
    const fn incomplete(epoch_changed: bool) -> Self {
        Self {
            committed: false,
            epoch_changed,
            outcome: ApplyOutcome::Incomplete,
        }
    }

    const fn committed(epoch_changed: bool) -> Self {
        Self {
            committed: true,
            epoch_changed,
            outcome: ApplyOutcome::Committed,
        }
    }

    const fn resync(epoch_changed: bool) -> Self {
        Self {
            committed: false,
            epoch_changed,
            outcome: ApplyOutcome::ResyncNeeded,
        }
    }
}

impl ParticipantView {
    fn from_proto(p: crate::proto::Participant) -> Self {
        let mut cur = Self {
            participant_id: p.participant_id,
            backstage: p.backstage,
            user_id: p.user_id,
            session_id: p.session_id,
            tracks: None,
            metadata: None,
        };
        apply_optional_fields(&mut cur, p.tracks, p.metadata);
        cur
    }
}

#[derive(Default)]
pub(crate) struct RouteSnapshot {
    by_ssrc: Vec<(u32, TrackRoute)>,
    by_id: Vec<Arc<ParticipantView>>,
}

impl RouteSnapshot {
    pub(crate) fn resolve_ssrc(&self, ssrc: u32) -> Option<TrackRoute> {
        resolve_ssrc_in(&self.by_ssrc, ssrc)
    }

    pub(crate) fn resolve_ssrc_media(
        &self,
        ssrc: u32,
        payload_type: u8,
    ) -> Option<ResolvedMediaRoute> {
        resolve_ssrc_media_in(&self.by_ssrc, &self.by_id, ssrc, payload_type)
    }

    #[cfg(feature = "transport")]
    pub(crate) fn publisher_session(&self, participant_id: u32) -> Option<&str> {
        let idx = find_participant_idx(&self.by_id, participant_id).ok()?;
        let s = self.by_id[idx].session_id.as_str();
        (!s.is_empty()).then_some(s)
    }
}

#[inline(never)]
fn find_participant_idx(by_id: &[Arc<ParticipantView>], pid: u32) -> Result<usize, usize> {
    by_id.binary_search_by_key(&pid, |p| p.participant_id)
}

#[inline(never)]
fn find_inbound_idx(inbound: &[InboundTrack], rid: u32) -> Result<usize, usize> {
    inbound.binary_search_by_key(&rid, |t| t.receiver_id)
}

fn resolve_ssrc_in(by_ssrc: &[(u32, TrackRoute)], ssrc: u32) -> Option<TrackRoute> {
    if ssrc == 0 {
        return None;
    }
    let idx = by_ssrc.binary_search_by_key(&ssrc, |(s, _)| *s).ok()?;
    Some(by_ssrc[idx].1)
}

#[inline(never)]
fn resolve_ssrc_media_in(
    by_ssrc: &[(u32, TrackRoute)],
    by_id: &[Arc<ParticipantView>],
    ssrc: u32,
    payload_type: u8,
) -> Option<ResolvedMediaRoute> {
    let route = resolve_ssrc_in(by_ssrc, ssrc)?;
    let mut res = ResolvedMediaRoute {
        participant_id: route.participant_id,
        track_id: route.track_id,
        receiver_id: route.receiver_id,
        layer_index: route.layer_index,
        is_rtx: route.is_rtx,
        is_red: false,
        track_type: TrackType::Unspecified,
        codec: CodecId::Unspecified,
        payload_type,
    };
    let track = find_participant_idx(by_id, route.participant_id)
        .ok()
        .and_then(|idx| by_id[idx].tracks.as_deref())
        .and_then(|tracks| tracks.iter().find(|t| t.track_id == route.track_id));

    let Some(track) = track else {
        if route.receiver_id != 0 && (payload_type == 96 || payload_type == 111) {
            res.codec = CodecId::Opus;
            return Some(res);
        }
        return None;
    };

    res.track_type = track.track_type;
    if !track.encodings.is_empty() {
        for enc in &track.encodings {
            if route.is_rtx {
                if enc.rtx_payload_type != 0 && u32::from(payload_type) == enc.rtx_payload_type {
                    res.is_rtx = true;
                    res.codec = enc.codec;
                    return Some(res);
                }
                continue;
            }
            if (enc.payload_type != 0 || enc.codec == CodecId::Pcmu)
                && u32::from(payload_type) == enc.payload_type
            {
                res.is_rtx = false;
                res.codec = enc.codec;
                return Some(res);
            }
            if enc.red_payload_type != 0 && u32::from(payload_type) == enc.red_payload_type {
                res.is_red = true;
                res.codec = enc.codec;
                return Some(res);
            }
        }
        return None;
    }

    if track.track_type == TrackType::Audio {
        if payload_type == 96 || payload_type == 111 {
            res.codec = CodecId::Opus;
            return Some(res);
        }
        return None;
    }

    Some(res)
}

/// Applies chunked `CallState` snapshots and deltas atomically.
#[derive(Debug, Default)]
pub struct CallStateStore {
    epoch: u32,
    version: u32,
    has_snapshot: bool,
    resync_needed: bool,
    session_id: String,
    truncated: bool,
    total: u32,
    anonymous: u32,
    pins: Vec<u32>,
    /// Kept sorted by `participant_id` (avoids pulling `BTreeMap` into `#![no_std]` builds).
    /// Stored as copy-on-write `Arc<ParticipantView>` so snapshots never deep-clone untouched records.
    by_id: Vec<Arc<ParticipantView>>,
    /// Kept sorted by FNV-1a 64-bit hash of `session_id` -> `participant_id` for O(log P) lookup.
    by_session: Vec<(u64, u32)>,
    inbound_epoch: u32,
    /// Kept sorted by `receiver_id` for zero-alloc binary-search lookup.
    inbound: Vec<InboundTrack>,
    /// Kept sorted by `ssrc` for zero-alloc binary-search routing.
    by_ssrc: Vec<(u32, TrackRoute)>,

    // Partial multi-chunk accumulation buffer.
    has_pending: bool,
    pend_epoch: u32,
    pend_ver: u32,
    pend_snap: bool,
    pend_next_idx: u32,
    pend_bytes: usize,
    pend_chunks: Vec<CallState>,
}

impl CallStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn epoch(&self) -> u32 {
        self.epoch
    }

    pub fn version(&self) -> u32 {
        self.version
    }

    pub fn has_snapshot(&self) -> bool {
        self.has_snapshot
    }

    pub fn needs_resync(&self) -> bool {
        self.resync_needed
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// Force a fresh snapshot before accepting further deltas (e.g. after a
    /// malformed reliable event or staged buffer overflow).
    pub fn mark_resync_needed(&mut self) {
        self.clear_pending();
        self.resync_needed = true;
    }

    /// Map an inbound RTP or RTX SSRC to its materialized track route.
    /// Per-subscriber `InboundTracks` bindings take precedence over `CallState`
    /// publisher SSRCs.
    pub fn resolve_ssrc(&self, ssrc: u32) -> Option<TrackRoute> {
        resolve_ssrc_in(&self.by_ssrc, ssrc)
    }

    pub(crate) fn snapshot_routes(&self) -> RouteSnapshot {
        if self.by_ssrc.is_empty() {
            return RouteSnapshot::default();
        }
        let mut by_id = Vec::new();
        for p in &self.by_id {
            if self
                .by_ssrc
                .iter()
                .any(|(_, r)| r.participant_id == p.participant_id)
            {
                by_id.push(Arc::clone(p));
            }
        }
        RouteSnapshot {
            by_ssrc: self.by_ssrc.clone(),
            by_id,
        }
    }

    /// Zero-allocation hot-path resolution of `(ssrc, payload_type)` to full media
    /// classification (participant, track, receiver slot, codec, RTX/RED).
    ///
    /// When the track advertises explicit `encodings`, `payload_type` must match one of
    /// `payload_type`, `rtx_payload_type`, or `red_payload_type`. For `Audio` tracks with
    /// no explicit encodings, canonical SFU Opus payload types (`96` and `111`) are accepted.
    /// If `InboundTracks` arrived before the `CallState` snapshot, canonical audio PTs
    /// (`96` and `111`) are permitted with `track_type == Unspecified` so 1-RTT audio is not
    /// dropped during migration.
    pub fn resolve_ssrc_media(&self, ssrc: u32, payload_type: u8) -> Option<ResolvedMediaRoute> {
        resolve_ssrc_media_in(&self.by_ssrc, &self.by_id, ssrc, payload_type)
    }

    /// Look up a downlink receiver slot binding by `receiver_id`.
    pub fn inbound_track(&self, receiver_id: u32) -> Option<InboundTrack> {
        if receiver_id == 0 {
            return None;
        }
        let idx = find_inbound_idx(&self.inbound, receiver_id).ok()?;
        self.inbound.get(idx).copied()
    }

    /// Return all active downlink receiver bindings sorted by `receiver_id`.
    pub fn inbound_tracks(&self) -> Vec<InboundTrack> {
        self.inbound.clone()
    }

    /// Zero-alloc check whether `(participant_id, track_id)` is currently bound in `inbound`.
    pub fn has_inbound_track(&self, participant_id: u32, track_id: u32) -> bool {
        self.inbound
            .iter()
            .any(|t| t.participant_id == participant_id && t.track_id == track_id)
    }

    /// Zero-alloc check whether `inbound` is currently empty.
    pub fn inbound_tracks_empty(&self) -> bool {
        self.inbound.is_empty()
    }

    /// Atomically transition the store on a new `Attached` event with session
    /// identity tracking. Clears pending chunks unconditionally, clears all call
    /// state on epoch change, and clears subscriber-scoped `inbound` bindings
    /// whenever `session_id` changes even within the same epoch.
    pub fn apply_attached_session(
        &mut self,
        session_id: &str,
        epoch: u32,
        upd: Option<&InboundTracks>,
    ) -> bool {
        self.clear_pending();
        let mut routes_dirty = false;
        let epoch_changed = epoch != 0 && self.epoch != 0 && epoch != self.epoch;
        let session_changed =
            !session_id.is_empty() && !self.session_id.is_empty() && session_id != self.session_id;
        if epoch_changed {
            self.by_id.clear();
            self.by_session.clear();
            self.pins.clear();
            self.total = 0;
            self.anonymous = 0;
            self.truncated = false;
            self.version = 0;
            self.has_snapshot = false;
            self.resync_needed = false;
            self.inbound.clear();
            self.epoch = epoch;
            self.inbound_epoch = epoch;
            routes_dirty = true;
        } else {
            if session_changed {
                // Cold rejoin in the same epoch replaces the session: invalidate the cached
                // snapshot so any interrupted replacement snapshot forces Resume(0, 0).
                self.version = 0;
                self.has_snapshot = false;
                self.resync_needed = false;
                if !self.inbound.is_empty() {
                    self.inbound.clear();
                    routes_dirty = true;
                }
            }
            if epoch != 0 {
                if self.inbound_epoch != 0
                    && epoch != self.inbound_epoch
                    && !self.inbound.is_empty()
                {
                    self.inbound.clear();
                    routes_dirty = true;
                }
                if self.epoch == 0 {
                    self.epoch = epoch;
                }
                self.inbound_epoch = epoch;
            }
        }
        if !session_id.is_empty() {
            self.session_id.clear();
            self.session_id.push_str(session_id);
        }
        if self.apply_inbound_inner(upd) {
            routes_dirty = true;
        }
        if routes_dirty {
            self.rebuild_ssrc_index();
        }
        routes_dirty
    }

    /// Apply a snapshot or incremental delta of downlink receiver bindings.
    /// If `epoch` is non-zero and differs from the previous inbound epoch,
    /// existing bindings are cleared before applying `upd`.
    pub fn apply_inbound_tracks(&mut self, epoch: u32, upd: Option<&InboundTracks>) -> bool {
        let mut routes_dirty = false;
        if epoch != 0
            && self.inbound_epoch != 0
            && epoch != self.inbound_epoch
            && !self.inbound.is_empty()
        {
            self.inbound.clear();
            routes_dirty = true;
        }
        if epoch != 0 {
            self.inbound_epoch = epoch;
        }
        if self.apply_inbound_inner(upd) {
            routes_dirty = true;
        }
        if routes_dirty {
            self.rebuild_ssrc_index();
        }
        routes_dirty
    }

    fn apply_inbound_inner(&mut self, upd: Option<&InboundTracks>) -> bool {
        let Some(u) = upd else {
            return false;
        };
        let mut routes_dirty = false;
        if u.is_snapshot && !self.inbound.is_empty() {
            self.inbound.clear();
            routes_dirty = true;
        }
        for &id in &u.removed_receiver_ids {
            if let Ok(idx) = find_inbound_idx(&self.inbound, id) {
                self.inbound.remove(idx);
                routes_dirty = true;
            }
        }
        for &tr in &u.tracks {
            if tr.receiver_id == 0 {
                continue;
            }
            if tr.participant_id == 0 || tr.track_id == 0 {
                if let Ok(idx) = find_inbound_idx(&self.inbound, tr.receiver_id) {
                    self.inbound.remove(idx);
                    routes_dirty = true;
                }
                continue;
            }
            match find_inbound_idx(&self.inbound, tr.receiver_id) {
                Ok(idx) => {
                    let prev = self.inbound[idx];
                    self.inbound[idx] = tr;
                    if prev.participant_id != tr.participant_id
                        || prev.track_id != tr.track_id
                        || prev.ssrc != tr.ssrc
                        || prev.rtx_ssrc != tr.rtx_ssrc
                    {
                        routes_dirty = true;
                    }
                }
                Err(idx) => {
                    if self.inbound.len() >= MAX_TRACKED_RECEIVERS {
                        continue;
                    }
                    self.inbound.insert(idx, tr);
                    routes_dirty = true;
                }
            }
        }
        routes_dirty
    }

    pub fn participant(&self, id: u32) -> Option<Arc<ParticipantView>> {
        let idx = find_participant_idx(&self.by_id, id).ok()?;
        self.by_id.get(idx).cloned()
    }

    pub fn participant_by_session(&self, session_id: &str) -> Option<Arc<ParticipantView>> {
        if session_id.is_empty() {
            return None;
        }
        let h = fnv1a_64(session_id.as_bytes());
        let start = self.by_session.partition_point(|&(k, _)| k < h);
        for &(k, pid) in &self.by_session[start..] {
            if k != h {
                break;
            }
            if let Some(p) = self.participant(pid) {
                if p.session_id == session_id {
                    return Some(p);
                }
            }
        }
        None
    }

    pub fn snapshot(&self) -> CallSnapshot {
        CallSnapshot {
            epoch: self.epoch,
            version: self.version,
            truncated: self.truncated,
            total: self.total,
            anonymous: self.anonymous,
            pins: self.pins.clone(),
            participants: self.by_id.clone(),
        }
    }

    /// Ingest one `CallState` chunk. Sequences start at `chunk_index == 0`
    /// (discarding any older partial buffer) and commit atomically when
    /// `more_chunks == false`.
    pub fn apply(&mut self, cs: CallState) -> ApplyResult {
        self.apply_with_delta(cs, false).0
    }

    /// Like [`Self::apply`], and when `collect_delta` is `true` and the chunk
    /// sequence commits, returns an `O(delta)` [`StateDelta`] sharing `Arc<ParticipantView>`
    /// pointers with the store.
    pub fn apply_with_delta(
        &mut self,
        cs: CallState,
        collect_delta: bool,
    ) -> (ApplyResult, Option<StateDelta>) {
        if cs.epoch == 0 {
            self.clear_pending();
            self.resync_needed = true;
            return (ApplyResult::resync(false), None);
        }

        let chunk_bytes = estimate_call_state_bytes(&cs);
        if chunk_bytes > MAX_PENDING_BYTES {
            self.clear_pending();
            self.resync_needed = true;
            return (ApplyResult::resync(false), None);
        }

        if cs.chunk_index == 0 {
            let epoch_changed = self.epoch != 0 && cs.epoch != self.epoch;
            if !cs.is_snapshot
                && (epoch_changed || !self.has_snapshot || self.resync_needed || self.has_pending)
            {
                self.clear_pending();
                self.resync_needed = true;
                return (ApplyResult::resync(epoch_changed), None);
            }
            self.pend_chunks.clear();
            self.has_pending = true;
            self.pend_epoch = cs.epoch;
            self.pend_ver = cs.version;
            self.pend_snap = cs.is_snapshot;
            self.pend_next_idx = 1;
            self.pend_bytes = chunk_bytes;
            self.pend_chunks.push(cs);
        } else {
            if !self.has_pending
                || cs.epoch != self.pend_epoch
                || cs.version != self.pend_ver
                || cs.is_snapshot != self.pend_snap
                || cs.chunk_index != self.pend_next_idx
                || self.pend_chunks.len() >= MAX_PENDING_CHUNKS
                || self.pend_bytes.saturating_add(chunk_bytes) > MAX_PENDING_BYTES
            {
                self.clear_pending();
                self.resync_needed = true;
                return (ApplyResult::resync(false), None);
            }
            self.pend_next_idx += 1;
            self.pend_bytes = self.pend_bytes.saturating_add(chunk_bytes);
            self.pend_chunks.push(cs);
        }

        let Some(last) = self.pend_chunks.last() else {
            return (ApplyResult::incomplete(false), None);
        };
        if last.more_chunks {
            return (ApplyResult::incomplete(false), None);
        }

        let epoch = last.epoch;
        let version = last.version;
        let is_snapshot = last.is_snapshot;
        let mut chunks = core::mem::take(&mut self.pend_chunks);
        self.has_pending = false;
        self.pend_next_idx = 0;
        self.pend_bytes = 0;

        let epoch_changed = self.epoch != 0 && epoch != self.epoch;
        if is_snapshot {
            // Reject same-epoch strictly lower-version snapshots; preserve `==`.
            if self.has_snapshot && self.epoch == epoch && version < self.version {
                chunks.clear();
                self.pend_chunks = chunks;
                return (ApplyResult::incomplete(false), None);
            }
        } else if epoch_changed {
            self.resync_needed = true;
            chunks.clear();
            self.pend_chunks = chunks;
            return (ApplyResult::resync(true), None);
        } else if !self.has_snapshot || self.resync_needed {
            chunks.clear();
            self.pend_chunks = chunks;
            return (ApplyResult::resync(false), None);
        } else if self.version > 0 && version <= self.version {
            // Stale delta (including version=0 rollback): ignore without forcing resync.
            chunks.clear();
            self.pend_chunks = chunks;
            return (ApplyResult::incomplete(false), None);
        }

        // Complete ALL validation BEFORE mutating any committed state.
        // - Snapshots only accept full records (both user_id and session_id non-empty).
        // - Deltas track effective membership in application order (including removals
        //   across chunks) with O(log N) BTreeSet lookups, rejecting unknown patches,
        //   patch-after-remove, and incomplete full records.
        if is_snapshot {
            for ch in &chunks {
                for p in &ch.participants {
                    let pid = p.participant_id;
                    if pid == 0 {
                        continue;
                    }
                    if p.user_id.is_empty() || p.session_id.is_empty() {
                        self.resync_needed = true;
                        chunks.clear();
                        self.pend_chunks = chunks;
                        return (ApplyResult::resync(false), None);
                    }
                }
            }
        } else {
            let mut added: BTreeSet<u32> = BTreeSet::new();
            let mut removed: BTreeSet<u32> = BTreeSet::new();
            for ch in &chunks {
                for &id in &ch.removed_participant_ids {
                    if id == 0 {
                        continue;
                    }
                    added.remove(&id);
                    removed.insert(id);
                }
                for p in &ch.participants {
                    let pid = p.participant_id;
                    if pid == 0 {
                        continue;
                    }
                    let has_user = !p.user_id.is_empty();
                    let has_sess = !p.session_id.is_empty();
                    if has_user != has_sess {
                        self.resync_needed = true;
                        chunks.clear();
                        self.pend_chunks = chunks;
                        return (ApplyResult::resync(false), None);
                    }
                    if has_user {
                        removed.remove(&pid);
                        added.insert(pid);
                    } else {
                        let exists = if added.contains(&pid) {
                            true
                        } else if removed.contains(&pid) {
                            false
                        } else {
                            find_participant_idx(&self.by_id, pid).is_ok()
                        };
                        if !exists {
                            self.resync_needed = true;
                            chunks.clear();
                            self.pend_chunks = chunks;
                            return (ApplyResult::resync(false), None);
                        }
                    }
                }
            }
        }

        let mut sessions_dirty = is_snapshot;
        if is_snapshot {
            self.by_id.clear();
            self.by_session.clear();
            self.pins.clear();
            self.total = 0;
            self.anonymous = 0;
            self.truncated = false;
            self.has_snapshot = true;
            self.resync_needed = false;
        }

        self.epoch = epoch;
        self.version = version;
        let mut routes_dirty = is_snapshot;
        if self.inbound_epoch != 0 && epoch != self.inbound_epoch {
            self.inbound.clear();
            self.inbound_epoch = epoch;
            routes_dirty = true;
        }
        let mut delta = collect_delta.then(|| StateDelta {
            epoch,
            version,
            is_snapshot,
            pins_changed: is_snapshot,
            ..Default::default()
        });
        // Collect only (participant_id, is_upsert) during application so repeated
        // patches to the same record within one commit do NOT retain intermediate
        // Arc clones (avoiding redundant Arc::make_mut deep clones) and dedup is O(delta log delta).
        let mut touched: Vec<(u32, bool)> = Vec::new();
        let mut seq_truncated = false;
        for ch in chunks.drain(..) {
            if ch.truncated {
                seq_truncated = true;
            }
            if let Some(cnt) = ch.participant_count {
                self.total = cnt.total;
                self.anonymous = cnt.anonymous;
            }
            if let Some(pins) = ch.pins {
                self.pins = pins.participant_ids;
                if let Some(d) = delta.as_mut() {
                    d.pins_changed = true;
                }
            }
            for id in ch.removed_participant_ids {
                if let Ok(idx) = find_participant_idx(&self.by_id, id) {
                    if self.by_id[idx].tracks.is_some() {
                        routes_dirty = true;
                    }
                    self.by_id.remove(idx);
                    sessions_dirty = true;
                    if collect_delta && !is_snapshot {
                        touched.push((id, false));
                    }
                }
            }
            for p in ch.participants {
                let pid = p.participant_id;
                if pid == 0 {
                    continue;
                }
                if p.tracks.is_some() {
                    routes_dirty = true;
                }
                let is_append = self
                    .by_id
                    .last()
                    .is_none_or(|last| last.participant_id < pid);
                let applied = if is_append {
                    if p.user_id.is_empty() || self.by_id.len() >= MAX_TRACKED_PARTICIPANTS {
                        seq_truncated = true;
                        false
                    } else {
                        self.by_id.push(Arc::new(ParticipantView::from_proto(p)));
                        sessions_dirty = true;
                        true
                    }
                } else {
                    match find_participant_idx(&self.by_id, pid) {
                        Ok(i) => {
                            if !p.user_id.is_empty() {
                                if self.by_id[i].tracks.is_some() {
                                    routes_dirty = true;
                                }
                                if self.by_id[i].session_id != p.session_id {
                                    sessions_dirty = true;
                                }
                                self.by_id[i] = Arc::new(ParticipantView::from_proto(p));
                            } else {
                                let cur = Arc::make_mut(&mut self.by_id[i]);
                                cur.backstage = p.backstage;
                                apply_optional_fields(cur, p.tracks, p.metadata);
                            }
                            true
                        }
                        Err(i) => {
                            if p.user_id.is_empty() || self.by_id.len() >= MAX_TRACKED_PARTICIPANTS
                            {
                                seq_truncated = true;
                                false
                            } else {
                                self.by_id
                                    .insert(i, Arc::new(ParticipantView::from_proto(p)));
                                sessions_dirty = true;
                                true
                            }
                        }
                    }
                };
                if applied && collect_delta && !is_snapshot {
                    touched.push((pid, true));
                }
            }
        }
        self.truncated = seq_truncated;
        if sessions_dirty {
            self.rebuild_session_index();
        }
        if routes_dirty {
            self.rebuild_ssrc_index();
        }
        if let Some(d) = delta.as_mut() {
            d.truncated = self.truncated;
            d.total = self.total;
            d.anonymous = self.anonymous;
            if is_snapshot {
                d.upserted = self.by_id.clone();
            } else if !touched.is_empty() {
                touched.sort_by_key(|(id, _)| *id);
                let len = touched.len();
                for i in 0..len {
                    if i + 1 < len && touched[i].0 == touched[i + 1].0 {
                        continue;
                    }
                    let (pid, is_upsert) = touched[i];
                    if is_upsert {
                        if let Ok(idx) = find_participant_idx(&self.by_id, pid) {
                            d.upserted.push(Arc::clone(&self.by_id[idx]));
                        }
                    } else {
                        d.removed.push(pid);
                    }
                }
            }
            if d.pins_changed {
                d.pins = self.pins.clone();
            }
        }
        if chunks.capacity() > 16 {
            self.pend_chunks = Vec::new();
        } else {
            self.pend_chunks = chunks;
        }
        (ApplyResult::committed(epoch_changed), delta)
    }

    fn rebuild_session_index(&mut self) {
        self.by_session.clear();
        self.by_session.reserve(self.by_id.len());
        for p in &self.by_id {
            if !p.session_id.is_empty() {
                self.by_session
                    .push((fnv1a_64(p.session_id.as_bytes()), p.participant_id));
            }
        }
        self.by_session.sort_unstable();
    }

    fn rebuild_ssrc_index(&mut self) {
        self.by_ssrc.clear();

        // Pass 1: collapse inherited inbound bindings (ssrc == 0 or rtx_ssrc == 0)
        // per (participant_id, track_id), keeping the highest receiver_id for each
        // slot. This eliminates the O(receivers * layers) Cartesian blowup.
        // self.inbound is sorted ascending by receiver_id.
        let mut inherited: Vec<((u32, u32), u32, u32)> = Vec::new();
        for tr in &self.inbound {
            if tr.ssrc != 0 && tr.rtx_ssrc != 0 {
                continue;
            }
            let rx_ssrc = if tr.ssrc == 0 { tr.receiver_id } else { 0 };
            let rx_rtx = if tr.rtx_ssrc == 0 { tr.receiver_id } else { 0 };
            inherited.push(((tr.participant_id, tr.track_id), rx_ssrc, rx_rtx));
        }
        if inherited.len() > 1 {
            // Stable sort preserves ascending receiver_id order within each key (O(R log R)).
            inherited.sort_by_key(|(k, _, _)| *k);
            let mut w = 0usize;
            for i in 1..inherited.len() {
                if inherited[i].0 == inherited[w].0 {
                    if inherited[i].1 != 0 {
                        inherited[w].1 = inherited[i].1;
                    }
                    if inherited[i].2 != 0 {
                        inherited[w].2 = inherited[i].2;
                    }
                } else {
                    w += 1;
                    inherited[w] = inherited[i];
                }
            }
            inherited.truncate(w + 1);
        }

        // Pass 2: emit each publisher layer SSRC once (capped to SFU limits),
        // attaching any resolved inherited receiver_id directly.
        for p in &self.by_id {
            let Some(tracks) = &p.tracks else {
                continue;
            };
            for tr in tracks.iter().take(MAX_TRACKS_PER_LIST) {
                if tr.track_id == 0 {
                    continue;
                }
                let (rx_ssrc, rx_rtx) = if inherited.is_empty() {
                    (0, 0)
                } else {
                    match inherited
                        .binary_search_by_key(&(p.participant_id, tr.track_id), |(k, _, _)| *k)
                    {
                        Ok(idx) => (inherited[idx].1, inherited[idx].2),
                        Err(_) => (0, 0),
                    }
                };
                for (li, layer) in tr.layers.iter().take(MAX_LAYERS_PER_TRACK).enumerate() {
                    if layer.ssrc != 0 {
                        self.by_ssrc.push((
                            layer.ssrc,
                            TrackRoute {
                                participant_id: p.participant_id,
                                track_id: tr.track_id,
                                receiver_id: rx_ssrc,
                                layer_index: li as u32,
                                is_rtx: false,
                            },
                        ));
                    }
                    if layer.rtx_ssrc != 0 {
                        self.by_ssrc.push((
                            layer.rtx_ssrc,
                            TrackRoute {
                                participant_id: p.participant_id,
                                track_id: tr.track_id,
                                receiver_id: rx_rtx,
                                layer_index: li as u32,
                                is_rtx: true,
                            },
                        ));
                    }
                }
            }
        }

        // Pass 3: append explicit inbound bindings after CallState/inherited
        // entries so explicit bindings take precedence on collision (and higher
        // receiver_id wins deterministically because self.inbound is ascending).
        for tr in &self.inbound {
            if tr.ssrc != 0 {
                self.by_ssrc.push((
                    tr.ssrc,
                    TrackRoute {
                        participant_id: tr.participant_id,
                        track_id: tr.track_id,
                        receiver_id: tr.receiver_id,
                        layer_index: 0,
                        is_rtx: false,
                    },
                ));
            }
            if tr.rtx_ssrc != 0 {
                self.by_ssrc.push((
                    tr.rtx_ssrc,
                    TrackRoute {
                        participant_id: tr.participant_id,
                        track_id: tr.track_id,
                        receiver_id: tr.receiver_id,
                        layer_index: 0,
                        is_rtx: true,
                    },
                ));
            }
        }

        // Stable sort preserves Pass 2 < Pass 3 order and ascending receiver_id order.
        self.by_ssrc.sort_by_key(|(s, _)| *s);
        let mut write = 0;
        let len = self.by_ssrc.len();
        for read in 0..len {
            if read + 1 < len && self.by_ssrc[read].0 == self.by_ssrc[read + 1].0 {
                continue;
            }
            self.by_ssrc[write] = self.by_ssrc[read];
            write += 1;
        }
        self.by_ssrc.truncate(write);
        if self.by_ssrc.capacity() > 256 && self.by_ssrc.capacity() > self.by_ssrc.len() * 4 {
            self.by_ssrc.shrink_to_fit();
        }
    }

    fn clear_pending(&mut self) {
        self.has_pending = false;
        self.pend_next_idx = 0;
        self.pend_bytes = 0;
        self.pend_chunks.clear();
    }
}

fn apply_optional_fields(
    cur: &mut ParticipantView,
    tracks: Option<crate::proto::TrackList>,
    metadata: Option<crate::proto::ParticipantMetadata>,
) {
    if let Some(tl) = tracks {
        cur.tracks = if tl.tracks.is_empty() {
            None
        } else {
            Some(tl.tracks)
        };
    }
    if let Some(md) = metadata {
        cur.metadata = if is_empty_metadata(&md) {
            None
        } else {
            Some(md)
        };
    }
}

fn is_empty_metadata(m: &ParticipantMetadata) -> bool {
    m.name.is_empty()
        && m.image.is_empty()
        && m.roles.is_empty()
        && m.custom.is_empty()
        && m.joined_at_offset_seconds == 0
}

#[inline]
fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{Participant, ParticipantCount, PinList, TrackList, TrackType};
    use alloc::vec;

    fn snap_chunk(
        epoch: u32,
        version: u32,
        idx: u32,
        more: bool,
        parts: Vec<Participant>,
    ) -> CallState {
        CallState {
            epoch,
            version,
            is_snapshot: true,
            chunk_index: idx,
            more_chunks: more,
            truncated: false,
            participant_count: if idx == 0 {
                Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                })
            } else {
                None
            },
            pins: if idx == 0 {
                Some(PinList {
                    participant_ids: vec![1],
                })
            } else {
                None
            },
            removed_participant_ids: vec![],
            participants: parts,
        }
    }

    #[test]
    fn chunked_snapshot_commits_atomically() {
        let mut store = CallStateStore::new();
        let p1 = Participant {
            participant_id: 1,
            user_id: "u1".into(),
            session_id: "s1".into(),
            metadata: Some(ParticipantMetadata {
                name: "Alice".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let p2 = Participant {
            participant_id: 2,
            user_id: "u2".into(),
            session_id: "s2".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 1,
                    track_type: TrackType::Audio,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };

        assert_eq!(
            store.apply(snap_chunk(10, 5, 0, true, vec![p1])),
            ApplyResult::incomplete(false)
        );
        // Not visible before final chunk.
        assert_eq!(store.epoch(), 0);
        assert!(store.participant(1).is_none());

        assert_eq!(
            store.apply(snap_chunk(10, 5, 1, false, vec![p2])),
            ApplyResult::committed(false)
        );
        let snap = store.snapshot();
        assert_eq!(
            (snap.epoch, snap.version, snap.total, snap.pins),
            (10, 5, 2, vec![1])
        );
        assert_eq!(snap.participants.len(), 2);
        assert_eq!(
            store.participant_by_session("s2").unwrap().participant_id,
            2
        );
    }

    #[test]
    fn out_of_order_and_overflow_discard_pending() {
        let mut store = CallStateStore::new();
        store.apply(snap_chunk(1, 1, 0, true, vec![]));
        // Gap in chunk index discards pending buffer.
        assert!(!store.apply(snap_chunk(1, 1, 2, false, vec![])).committed);
        assert_eq!(store.epoch(), 0);

        // Overflow MAX_PENDING_CHUNKS discards buffer.
        for i in 0..MAX_PENDING_CHUNKS as u32 {
            assert!(!store.apply(snap_chunk(1, 2, i, true, vec![])).committed);
        }
        assert!(
            !store
                .apply(snap_chunk(1, 2, MAX_PENDING_CHUNKS as u32, false, vec![]))
                .committed
        );
        assert_eq!(store.epoch(), 0);
    }

    #[test]
    fn empty_presence_clears_metadata_tracks_and_pins() {
        let mut store = CallStateStore::new();
        let p = Participant {
            participant_id: 7,
            user_id: "u7".into(),
            session_id: "s7".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 1,
                    track_type: TrackType::Video,
                    ..Default::default()
                }],
            }),
            metadata: Some(ParticipantMetadata {
                name: "Bob".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(store.apply(snap_chunk(5, 1, 0, false, vec![p])).committed);

        // Delta omitting tracks and metadata preserves both.
        let preserve = CallState {
            epoch: 5,
            version: 2,
            participants: vec![Participant {
                participant_id: 7,
                backstage: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(store.apply(preserve).committed);
        let cur = store.participant(7).unwrap();
        assert!(cur.backstage);
        assert!(cur.tracks.is_some());
        assert_eq!(cur.metadata.as_ref().unwrap().name, "Bob");

        // Delta with empty TrackList, empty ParticipantMetadata, and empty PinList clears all three.
        let clear_all = CallState {
            epoch: 5,
            version: 3,
            pins: Some(PinList::default()),
            participants: vec![Participant {
                participant_id: 7,
                backstage: false,
                tracks: Some(TrackList::default()),
                metadata: Some(ParticipantMetadata::default()),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(store.apply(clear_all).committed);
        let cur = store.participant(7).unwrap();
        assert!(!cur.backstage);
        assert!(cur.tracks.is_none());
        assert!(cur.metadata.is_none());
        assert!(store.snapshot().pins.is_empty());
    }

    #[test]
    fn epoch_change_and_stale_delta_handling() {
        let mut store = CallStateStore::new();
        assert!(store.apply(snap_chunk(1, 5, 0, false, vec![])).committed);

        // Stale delta ignored.
        let stale = CallState {
            epoch: 1,
            version: 5,
            ..Default::default()
        };
        assert_eq!(store.apply(stale), ApplyResult::incomplete(false));

        // Delta from new epoch reports epoch_changed + ResyncNeeded without committing.
        let new_epoch_delta = CallState {
            epoch: 2,
            version: 1,
            ..Default::default()
        };
        assert_eq!(store.apply(new_epoch_delta), ApplyResult::resync(true));
        assert_eq!(store.epoch(), 1);
        assert!(store.needs_resync());

        // Snapshot from new epoch commits and wipes previous state.
        let r = store.apply(snap_chunk(2, 1, 0, false, vec![]));
        assert_eq!(r, ApplyResult::committed(true));
        assert!(!store.needs_resync());
        assert_eq!((store.epoch(), store.version()), (2, 1));
    }

    #[test]
    fn tracks_capped_at_max_tracked_participants() {
        let mut store = CallStateStore::new();
        let parts: Vec<Participant> = (1..=(MAX_TRACKED_PARTICIPANTS as u32 + 5))
            .map(|id| Participant {
                participant_id: id,
                user_id: "u".into(),
                session_id: "s".into(),
                ..Default::default()
            })
            .collect();
        assert!(store.apply(snap_chunk(1, 1, 0, false, parts)).committed);
        let snap = store.snapshot();
        assert_eq!(snap.participants.len(), MAX_TRACKED_PARTICIPANTS);
        assert!(snap.truncated);
    }

    #[test]
    fn resolve_ssrc_tracks_layers_rtx_and_clears() {
        use crate::proto::Layer;

        let mut store = CallStateStore::new();
        assert_eq!(store.resolve_ssrc(0), None);
        assert_eq!(store.resolve_ssrc(100), None);

        let p1 = Participant {
            participant_id: 1,
            user_id: "u1".into(),
            session_id: "s1".into(),
            tracks: Some(TrackList {
                tracks: vec![
                    Track {
                        track_id: 10,
                        track_type: TrackType::Audio,
                        layers: vec![Layer {
                            ssrc: 1001,
                            rtx_ssrc: 2001,
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    Track {
                        track_id: 20,
                        track_type: TrackType::Video,
                        layers: vec![
                            Layer {
                                ssrc: 3001,
                                rtx_ssrc: 4001,
                                ..Default::default()
                            },
                            Layer {
                                ssrc: 3002,
                                rtx_ssrc: 0,
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    },
                ],
            }),
            ..Default::default()
        };
        assert!(store.apply(snap_chunk(1, 1, 0, false, vec![p1])).committed);
        assert_eq!(store.resolve_ssrc(0), None);
        assert_eq!(
            store.resolve_ssrc(1001),
            Some(TrackRoute {
                participant_id: 1,
                track_id: 10,
                receiver_id: 0,
                layer_index: 0,
                is_rtx: false
            })
        );
        assert_eq!(
            store.resolve_ssrc(2001),
            Some(TrackRoute {
                participant_id: 1,
                track_id: 10,
                receiver_id: 0,
                layer_index: 0,
                is_rtx: true
            })
        );
        assert_eq!(
            store.resolve_ssrc(3002),
            Some(TrackRoute {
                participant_id: 1,
                track_id: 20,
                receiver_id: 0,
                layer_index: 1,
                is_rtx: false
            })
        );
        assert!(store.resolve_ssrc(4001).unwrap().is_rtx);

        // Metadata-only delta preserves SSRC routes.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: vec![Participant {
                        participant_id: 1,
                        backstage: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        assert!(store.resolve_ssrc(1001).is_some());

        // Empty TrackList clears routes.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 3,
                    participants: vec![Participant {
                        participant_id: 1,
                        tracks: Some(TrackList::default()),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        assert_eq!(store.resolve_ssrc(1001), None);
        assert_eq!(store.resolve_ssrc(3002), None);

        // Populate again, then verify removal and epoch snapshot wipe.
        let p2 = Participant {
            participant_id: 2,
            user_id: "u2".into(),
            session_id: "s2".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 5,
                    track_type: TrackType::Audio,
                    layers: vec![Layer {
                        ssrc: 5005,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        assert!(store.apply(snap_chunk(2, 1, 0, false, vec![p2])).committed);
        assert_eq!(store.resolve_ssrc(5005).unwrap().participant_id, 2);
        assert!(
            store
                .apply(CallState {
                    epoch: 2,
                    version: 2,
                    removed_participant_ids: vec![2],
                    ..Default::default()
                })
                .committed
        );
        assert_eq!(store.resolve_ssrc(5005), None);
    }

    #[test]
    fn inbound_tracks_snapshot_delta_remap_and_epoch() {
        use crate::proto::Layer;

        let mut store = CallStateStore::new();
        let p1 = Participant {
            participant_id: 1,
            user_id: "alice".into(),
            session_id: "s-alice".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 10,
                    track_type: TrackType::Video,
                    layers: vec![Layer {
                        ssrc: 1001,
                        rtx_ssrc: 2001,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        assert!(store.apply(snap_chunk(1, 1, 0, false, vec![p1])).committed);

        // Snapshot overrides CallState SSRC 1001 with receiver 1.
        assert!(store.apply_inbound_tracks(
            1,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: vec![
                    InboundTrack {
                        receiver_id: 2,
                        participant_id: 3,
                        track_id: 30,
                        paused: false,
                        ssrc: 3001,
                        rtx_ssrc: 0,
                    },
                    InboundTrack {
                        receiver_id: 1,
                        participant_id: 1,
                        track_id: 10,
                        paused: false,
                        ssrc: 1001,
                        rtx_ssrc: 2001,
                    },
                ],
                removed_receiver_ids: vec![],
            })
        ));
        assert_eq!(
            store.resolve_ssrc(1001),
            Some(TrackRoute {
                participant_id: 1,
                track_id: 10,
                receiver_id: 1,
                layer_index: 0,
                is_rtx: false
            })
        );
        assert_eq!(
            store.resolve_ssrc(2001),
            Some(TrackRoute {
                participant_id: 1,
                track_id: 10,
                receiver_id: 1,
                layer_index: 0,
                is_rtx: true
            })
        );
        assert_eq!(
            store
                .inbound_tracks()
                .iter()
                .map(|t| t.receiver_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );

        // Incremental remap switches receiver 1 from Alice to Bob on same SSRC.
        store.apply_inbound_tracks(
            0,
            Some(&InboundTracks {
                is_snapshot: false,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 20,
                    paused: true,
                    ssrc: 1001,
                    rtx_ssrc: 2001,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        assert_eq!(
            store.resolve_ssrc(1001),
            Some(TrackRoute {
                participant_id: 2,
                track_id: 20,
                receiver_id: 1,
                layer_index: 0,
                is_rtx: false
            })
        );
        assert!(store.inbound_track(1).unwrap().paused);

        // Changing SSRC on receiver 1 evicts old SSRC override (falls back to CallState).
        store.apply_inbound_tracks(
            0,
            Some(&InboundTracks {
                is_snapshot: false,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 20,
                    paused: false,
                    ssrc: 4001,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        assert_eq!(store.resolve_ssrc(4001).unwrap().participant_id, 2);
        let fallback = store.resolve_ssrc(1001).unwrap();
        assert_eq!((fallback.participant_id, fallback.receiver_id), (1, 0));

        // Removal via removed_receiver_ids and unbind via zero IDs.
        store.apply_inbound_tracks(
            0,
            Some(&InboundTracks {
                is_snapshot: false,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    ..Default::default()
                }],
                removed_receiver_ids: vec![2],
            }),
        );
        assert!(store.inbound_tracks().is_empty());
        assert_eq!(store.resolve_ssrc(3001), None);

        // Attached(epoch: 2) followed by CallState(epoch: 2) preserves bindings.
        store.apply_inbound_tracks(
            2,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 5,
                    participant_id: 9,
                    track_id: 1,
                    paused: false,
                    ssrc: 9001,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        assert!(store.apply(snap_chunk(2, 1, 0, false, vec![])).committed);
        assert_eq!(store.resolve_ssrc(9001).unwrap().receiver_id, 5);

        // Epoch jump in CallState wipes bindings.
        assert!(store.apply(snap_chunk(3, 1, 0, false, vec![])).committed);
        assert!(store.inbound_tracks().is_empty());
        assert_eq!(store.resolve_ssrc(9001), None);

        // Empty snapshot clears all.
        store.apply_inbound_tracks(
            3,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 3,
                    paused: false,
                    ssrc: 5555,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        store.apply_inbound_tracks(
            3,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: vec![],
                removed_receiver_ids: vec![],
            }),
        );
        assert!(store.inbound_tracks().is_empty());
    }

    #[test]
    fn zero_ssrc_inherit_zero_ver_reject_pause_only_and_attached_wipe() {
        use crate::proto::Layer;

        let mut store = CallStateStore::new();
        let p1 = Participant {
            participant_id: 10,
            user_id: "alice".into(),
            session_id: "s-alice".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 2,
                    track_type: TrackType::Video,
                    layers: vec![Layer {
                        ssrc: 7001,
                        rtx_ssrc: 7002,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        assert!(store.apply(snap_chunk(1, 5, 0, false, vec![p1])).committed);

        // Zero-version delta must not roll back version 5.
        assert!(
            !store
                .apply(CallState {
                    epoch: 1,
                    version: 0,
                    ..Default::default()
                })
                .committed
        );
        assert_eq!(store.version(), 5);

        // InboundTrack with ssrc=0 inherits publisher layer SSRCs and attaches receiver_id.
        assert!(store.apply_inbound_tracks(
            1,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 7,
                    participant_id: 10,
                    track_id: 2,
                    paused: false,
                    ssrc: 0,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            })
        ));
        assert_eq!(
            store.resolve_ssrc(7001),
            Some(TrackRoute {
                participant_id: 10,
                track_id: 2,
                receiver_id: 7,
                layer_index: 0,
                is_rtx: false
            })
        );
        assert_eq!(
            store.resolve_ssrc(7002),
            Some(TrackRoute {
                participant_id: 10,
                track_id: 2,
                receiver_id: 7,
                layer_index: 0,
                is_rtx: true
            })
        );

        // Pause-only update skips route index rebuild (returns false).
        assert!(!store.apply_inbound_tracks(
            0,
            Some(&InboundTracks {
                is_snapshot: false,
                tracks: vec![InboundTrack {
                    receiver_id: 7,
                    participant_id: 10,
                    track_id: 2,
                    paused: true,
                    ssrc: 0,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            })
        ));
        assert!(store.inbound_track(7).unwrap().paused);

        // A new epoch wipes stale participants and routes atomically.
        assert!(store.apply_attached_session("", 2, None));
        assert_eq!(store.epoch(), 2);
        assert_eq!(store.resolve_ssrc(7001), None);
        assert!(store.snapshot().participants.is_empty());
    }

    #[test]
    fn session_change_same_epoch_clears_inbound_and_resync_blocks_deltas() {
        let mut store = CallStateStore::new();
        // Delta before any snapshot is rejected with ResyncNeeded.
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 1,
                ..Default::default()
            }),
            ApplyResult::resync(false)
        );
        assert!(store.needs_resync());

        // Attached with session A + inbound binding.
        store.apply_attached_session(
            "sess-A",
            1,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 5,
                    track_id: 1,
                    ssrc: 5555,
                    ..Default::default()
                }],
                removed_receiver_ids: vec![],
            }),
        );
        assert_eq!(store.resolve_ssrc(5555).unwrap().receiver_id, 1);
        assert!(store.apply(snap_chunk(1, 5, 0, false, vec![])).committed);

        // Same-epoch lower-version snapshot is rejected; equal version is preserved.
        assert_eq!(
            store.apply(snap_chunk(1, 4, 0, false, vec![])),
            ApplyResult::incomplete(false)
        );
        assert_eq!(store.version(), 5);
        assert!(store.apply(snap_chunk(1, 5, 0, false, vec![])).committed);

        // Cold rejoin in SAME epoch with new session_id clears stale inbound routes and pending chunks.
        assert_eq!(
            store.apply(snap_chunk(1, 6, 0, true, vec![])),
            ApplyResult::incomplete(false)
        );
        store.apply_attached_session("sess-B", 1, None);
        assert_eq!(store.session_id(), "sess-B");
        assert!(store.inbound_tracks().is_empty());
        assert_eq!(store.resolve_ssrc(5555), None);

        // Gap in chunk sequence forces resync and blocks subsequent deltas until snapshot.
        store.apply(snap_chunk(1, 7, 0, true, vec![]));
        assert_eq!(
            store.apply(snap_chunk(1, 7, 2, false, vec![])),
            ApplyResult::resync(false)
        );
        assert!(store.needs_resync());
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 8,
                ..Default::default()
            }),
            ApplyResult::resync(false)
        );
        assert!(store.apply(snap_chunk(1, 8, 0, false, vec![])).committed);
        assert!(!store.needs_resync());
    }

    #[test]
    fn inherited_route_rebuild_deduplicates_without_cartesian_explosion() {
        use crate::proto::Layer;

        let mut store = CallStateStore::new();
        let layers: Vec<Layer> = (0..10)
            .map(|i| Layer {
                ssrc: 8000 + i,
                rtx_ssrc: 9000 + i,
                ..Default::default()
            })
            .collect();
        let p = Participant {
            participant_id: 1,
            user_id: "pub".into(),
            session_id: "s-pub".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 1,
                    track_type: TrackType::Video,
                    layers,
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        assert!(store.apply(snap_chunk(1, 1, 0, false, vec![p])).committed);

        // 500 receivers all inheriting (participant 1, track 1): only MAX_LAYERS_PER_TRACK * 2
        // routes are indexed and highest receiver_id (500) wins deterministically.
        let tracks = (1..=500u32)
            .map(|rx| InboundTrack {
                receiver_id: rx,
                participant_id: 1,
                track_id: 1,
                ssrc: 0,
                rtx_ssrc: 0,
                paused: false,
            })
            .collect();
        store.apply_inbound_tracks(
            1,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks,
                removed_receiver_ids: vec![],
            }),
        );
        assert_eq!(store.by_ssrc.len(), MAX_LAYERS_PER_TRACK * 2);
        assert_eq!(store.resolve_ssrc(8000).unwrap().receiver_id, 500);
        assert_eq!(store.resolve_ssrc(9000).unwrap().receiver_id, 500);
        // Layers beyond MAX_LAYERS_PER_TRACK are capped out.
        assert_eq!(store.resolve_ssrc(8009), None);
    }

    #[test]
    fn validate_attached_checks_identity_epoch_and_24bit_id() {
        use crate::proto::Attached;

        assert!(validate_attached(&Attached {
            session_id: "s".into(),
            epoch: 1,
            self_participant_id: 1,
            ..Default::default()
        })
        .is_ok());
        assert!(validate_attached(&Attached {
            session_id: "".into(),
            epoch: 1,
            self_participant_id: 1,
            ..Default::default()
        })
        .is_err());
        assert!(validate_attached(&Attached {
            session_id: "s".into(),
            epoch: 0,
            self_participant_id: 1,
            ..Default::default()
        })
        .is_err());
        assert!(validate_attached(&Attached {
            session_id: "s".into(),
            epoch: 1,
            self_participant_id: 0,
            ..Default::default()
        })
        .is_err());
        assert!(validate_attached(&Attached {
            session_id: "s".into(),
            epoch: 1,
            self_participant_id: u32::MAX,
            ..Default::default()
        })
        .is_ok());
    }

    #[test]
    fn snapshot_uses_cow_arc_sharing_for_untouched_participants() {
        let mut store = CallStateStore::new();
        let p1 = Participant {
            participant_id: 1,
            user_id: "u1".into(),
            session_id: "s1".into(),
            metadata: Some(ParticipantMetadata {
                name: "Alice".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let p2 = Participant {
            participant_id: 2,
            user_id: "u2".into(),
            session_id: "s2".into(),
            metadata: Some(ParticipantMetadata {
                name: "Bob".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            store
                .apply(snap_chunk(1, 1, 0, false, vec![p1, p2]))
                .committed
        );
        let snap1 = store.snapshot();

        // Mutate only participant 2 while snap1 is still held.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: vec![Participant {
                        participant_id: 2,
                        backstage: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        let snap2 = store.snapshot();

        // Untouched participant 1 shares the exact Arc allocation across snapshots.
        assert!(Arc::ptr_eq(&snap1.participants[0], &snap2.participants[0]));
        // Mutated participant 2 was cloned copy-on-write; snap1 remains immutable.
        assert!(!Arc::ptr_eq(&snap1.participants[1], &snap2.participants[1]));
        assert!(!snap1.participants[1].backstage);
        assert!(snap2.participants[1].backstage);
    }

    #[test]
    fn stress_5000_participants_cow_and_chunk_limits() {
        use crate::proto::Layer;

        let mut store = CallStateStore::new();
        let count = 5_000u32;
        let parts: Vec<Participant> = (1..=count)
            .map(|id| Participant {
                participant_id: id,
                user_id: alloc::format!("user-{id}"),
                session_id: alloc::format!("sess-{id}"),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        layers: vec![Layer {
                            ssrc: 100_000 + id,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                metadata: Some(ParticipantMetadata {
                    name: alloc::format!("Participant {id}"),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect();
        assert_eq!(
            store.apply(snap_chunk(1, 1, 0, false, parts)),
            ApplyResult::committed(false)
        );
        let base_snap = store.snapshot();
        assert_eq!(base_snap.participants.len(), count as usize);

        // Apply 200 single-participant deltas while holding base_snap, taking a snapshot each time.
        let mut latest_snap = base_snap.clone();
        for id in 1..=200u32 {
            assert_eq!(
                store.apply(CallState {
                    epoch: 1,
                    version: 1 + id,
                    participants: vec![Participant {
                        participant_id: id,
                        backstage: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ApplyResult::committed(false)
            );
            latest_snap = store.snapshot();
        }

        // All 4,800 untouched participants share the exact same Arc allocation.
        for idx in 200..count as usize {
            assert!(Arc::ptr_eq(
                &base_snap.participants[idx],
                &latest_snap.participants[idx]
            ));
        }
        // All 200 mutated participants diverged copy-on-write without mutating base_snap.
        for idx in 0..200usize {
            assert!(!Arc::ptr_eq(
                &base_snap.participants[idx],
                &latest_snap.participants[idx]
            ));
            assert!(!base_snap.participants[idx].backstage);
            assert!(latest_snap.participants[idx].backstage);
        }

        // > MAX_PENDING_CHUNKS forces ResyncNeeded and blocks subsequent deltas until snapshot.
        for i in 0..MAX_PENDING_CHUNKS as u32 {
            assert_eq!(
                store.apply(snap_chunk(1, 300, i, true, vec![])),
                ApplyResult::incomplete(false)
            );
        }
        assert_eq!(
            store.apply(snap_chunk(1, 300, MAX_PENDING_CHUNKS as u32, false, vec![])),
            ApplyResult::resync(false)
        );
        assert!(store.needs_resync());
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 301,
                ..Default::default()
            }),
            ApplyResult::resync(false)
        );

        // Single chunk exceeding MAX_PENDING_BYTES forces ResyncNeeded.
        let huge_chunk = CallState {
            epoch: 1,
            version: 302,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 1,
                user_id: "u1".into(),
                session_id: "s1".into(),
                metadata: Some(ParticipantMetadata {
                    custom: vec![0u8; MAX_PENDING_BYTES + 1],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(store.apply(huge_chunk), ApplyResult::resync(false));
        assert!(store.needs_resync());

        // Fresh valid snapshot clears ResyncNeeded.
        assert_eq!(
            store.apply(snap_chunk(1, 303, 0, false, vec![])),
            ApplyResult::committed(false)
        );
        assert!(!store.needs_resync());
    }

    #[test]
    fn state_delta_emits_incremental_arc_records_and_pins() {
        let mut store = CallStateStore::new();
        let p1 = Participant {
            participant_id: 1,
            user_id: "u1".into(),
            session_id: "s1".into(),
            ..Default::default()
        };
        let p2 = Participant {
            participant_id: 2,
            user_id: "u2".into(),
            session_id: "s2".into(),
            ..Default::default()
        };

        // Initial snapshot emits full upserted set and pins_changed=true.
        let (res, d_snap) = store.apply_with_delta(snap_chunk(1, 1, 0, false, vec![p1, p2]), true);
        assert_eq!(res, ApplyResult::committed(false));
        let d_snap = d_snap.unwrap();
        assert!(d_snap.is_snapshot);
        assert!(d_snap.pins_changed);
        assert_eq!(d_snap.pins, vec![1]);
        assert_eq!(d_snap.upserted.len(), 2);
        assert!(d_snap.removed.is_empty());
        assert!(Arc::ptr_eq(
            &d_snap.upserted[0],
            &store.participant(1).unwrap()
        ));

        // Single-participant delta emits only the mutated participant (O(delta)).
        let (res, d_upd) = store.apply_with_delta(
            CallState {
                epoch: 1,
                version: 2,
                participants: vec![Participant {
                    participant_id: 2,
                    backstage: true,
                    ..Default::default()
                }],
                ..Default::default()
            },
            true,
        );
        assert_eq!(res, ApplyResult::committed(false));
        let d_upd = d_upd.unwrap();
        assert!(!d_upd.is_snapshot);
        assert!(!d_upd.pins_changed);
        assert!(d_upd.pins.is_empty());
        assert_eq!(d_upd.upserted.len(), 1);
        assert_eq!(d_upd.upserted[0].participant_id, 2);
        assert!(d_upd.upserted[0].backstage);
        assert!(Arc::ptr_eq(
            &d_upd.upserted[0],
            &store.participant(2).unwrap()
        ));
        // Untouched participant 1 still shares its original Arc pointer.
        assert!(Arc::ptr_eq(
            &d_snap.upserted[0],
            &store.participant(1).unwrap()
        ));

        // Removal + pins update.
        let (res, d_rm) = store.apply_with_delta(
            CallState {
                epoch: 1,
                version: 3,
                pins: Some(PinList {
                    participant_ids: vec![2],
                }),
                removed_participant_ids: vec![1, 999],
                ..Default::default()
            },
            true,
        );
        assert_eq!(res, ApplyResult::committed(false));
        let d_rm = d_rm.unwrap();
        assert!(d_rm.pins_changed);
        assert_eq!(d_rm.pins, vec![2]);
        assert!(d_rm.upserted.is_empty());
        assert_eq!(d_rm.removed, vec![1]);

        // Epoch change snapshot resets cleanly and marks is_snapshot.
        let (res, d_ep) = store.apply_with_delta(snap_chunk(2, 1, 0, false, vec![]), true);
        assert_eq!(res, ApplyResult::committed(true));
        let d_ep = d_ep.unwrap();
        assert!(d_ep.is_snapshot);
        assert_eq!(d_ep.epoch, 2);
        assert!(d_ep.upserted.is_empty());

        // collect_delta=false skips delta allocation completely.
        let (res, none_d) = store.apply_with_delta(snap_chunk(2, 2, 0, false, vec![]), false);
        assert_eq!(res, ApplyResult::committed(false));
        assert!(none_d.is_none());

        // Unknown patch (empty user_id for absent ID) rejected cleanly with ResyncNeeded.
        let (bad_res, bad_d) = store.apply_with_delta(
            CallState {
                epoch: 2,
                version: 3,
                participants: vec![Participant {
                    participant_id: 999,
                    backstage: true,
                    ..Default::default()
                }],
                ..Default::default()
            },
            true,
        );
        assert_eq!(bad_res, ApplyResult::resync(false));
        assert!(bad_d.is_none());
        assert!(store.participant(999).is_none());
        assert_eq!(store.version(), 2);
        assert!(store.needs_resync());
    }

    #[test]
    fn validation_atomic_snapshot_remove_patch_cursor_and_identities() {
        use crate::proto::Layer;

        let mut store = CallStateStore::new();
        let alice = Participant {
            participant_id: 1,
            user_id: "alice".into(),
            session_id: "sess-alice".into(),
            tracks: Some(TrackList {
                tracks: vec![Track {
                    track_id: 10,
                    track_type: TrackType::Audio,
                    layers: vec![Layer {
                        ssrc: 1111,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        let bob = Participant {
            participant_id: 9,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            ..Default::default()
        };
        store.apply_attached_session("sess-me", 1, None);
        assert!(
            store
                .apply(snap_chunk(1, 5, 0, false, vec![alice, bob]))
                .committed
        );

        // P1 #9: Invalid snapshot containing a patch must NOT wipe committed state or SSRC routes.
        let bad_snap = CallState {
            epoch: 1,
            version: 6,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 1,
                backstage: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(store.apply(bad_snap), ApplyResult::resync(false));
        assert!(store.needs_resync());
        assert_eq!(store.version(), 5);
        assert!(store.participant(1).is_some());
        assert!(store.participant(9).is_some());
        assert_eq!(store.resolve_ssrc(1111).unwrap().participant_id, 1);

        // Clear resync with valid snapshot at v6.
        let alice2 = Participant {
            participant_id: 1,
            user_id: "alice".into(),
            session_id: "sess-alice".into(),
            ..Default::default()
        };
        let bob2 = Participant {
            participant_id: 9,
            user_id: "bob".into(),
            session_id: "sess-bob".into(),
            ..Default::default()
        };
        assert!(
            store
                .apply(snap_chunk(1, 6, 0, false, vec![alice2, bob2]))
                .committed
        );

        // P1 #10: Delta removing 9 in chunk 0 and patching 9 in chunk 1 must be rejected atomically.
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 7,
                chunk_index: 0,
                more_chunks: true,
                removed_participant_ids: vec![9],
                ..Default::default()
            }),
            ApplyResult::incomplete(false)
        );
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 7,
                chunk_index: 1,
                more_chunks: false,
                participants: vec![Participant {
                    participant_id: 9,
                    backstage: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ApplyResult::resync(false)
        );
        assert!(store.participant(9).is_some());
        assert_eq!(store.version(), 6);

        // Recover with valid snapshot at v7, then verify remove(9) + full insert(9) + patch(9) succeeds.
        assert!(
            store
                .apply(snap_chunk(
                    1,
                    7,
                    0,
                    false,
                    vec![Participant {
                        participant_id: 9,
                        user_id: "bob".into(),
                        session_id: "sess-bob".into(),
                        ..Default::default()
                    }]
                ))
                .committed
        );
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 8,
                    removed_participant_ids: vec![9],
                    participants: vec![
                        Participant {
                            participant_id: 9,
                            user_id: "bob".into(),
                            session_id: "sess-bob-2".into(),
                            ..Default::default()
                        },
                        Participant {
                            participant_id: 9,
                            backstage: true,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                })
                .committed
        );
        let p9 = store.participant(9).unwrap();
        assert_eq!(p9.session_id, "sess-bob-2");
        assert!(p9.backstage);

        // P2 #16: Incomplete full record (user_id without session_id, or vice versa) rejected.
        assert_eq!(
            store.apply(snap_chunk(
                1,
                9,
                0,
                false,
                vec![Participant {
                    participant_id: 2,
                    user_id: "u2".into(),
                    session_id: String::new(),
                    ..Default::default()
                }]
            )),
            ApplyResult::resync(false)
        );
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 10,
                participants: vec![Participant {
                    participant_id: 9,
                    user_id: String::new(),
                    session_id: "only-sess".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ApplyResult::resync(false)
        );

        // P1 #11: Same-epoch cold rejoin invalidates snapshot cursor so Resume sends (0, 0).
        assert!(store.apply(snap_chunk(1, 10, 0, false, vec![])).committed);
        assert!(store.has_snapshot());
        assert_eq!(store.version(), 10);
        store.apply_attached_session("sess-me-2", 1, None);
        assert!(!store.has_snapshot());
        assert_eq!(store.version(), 0);
        assert_eq!(
            store.apply(CallState {
                epoch: 1,
                version: 11,
                ..Default::default()
            }),
            ApplyResult::resync(false)
        );
    }

    #[test]
    fn large_10k_snapshot_validates_non_quadratically() {
        let mut store = CallStateStore::new();
        let parts: Vec<Participant> = (1..=10_000u32)
            .map(|id| Participant {
                participant_id: id,
                user_id: alloc::format!("u{id}"),
                session_id: alloc::format!("s{id}"),
                ..Default::default()
            })
            .collect();
        assert_eq!(
            store.apply(snap_chunk(1, 1, 0, false, parts)),
            ApplyResult::committed(false)
        );
        assert_eq!(
            store.snapshot().participants.len(),
            MAX_TRACKED_PARTICIPANTS
        );
        assert!(!store.snapshot().truncated);
    }

    #[test]
    fn resolve_ssrc_media_classifies_primary_rtx_red_and_sfu_audio_pt() {
        use crate::proto::{Encoding, Layer, TrackList};

        let mut store = CallStateStore::new();
        store.apply_attached_session(
            "s1",
            1,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: alloc::vec![
                    InboundTrack {
                        receiver_id: 5,
                        participant_id: 10,
                        track_id: 2,
                        ssrc: 1001,
                        rtx_ssrc: 1002,
                        ..Default::default()
                    },
                    InboundTrack {
                        receiver_id: 6,
                        participant_id: 11,
                        track_id: 3,
                        ssrc: 2001,
                        ..Default::default()
                    },
                    InboundTrack {
                        receiver_id: 7,
                        participant_id: 12,
                        track_id: 4,
                        ssrc: 3001,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
        );
        // Before CallState snapshot arrives, canonical audio PTs 96 & 111 pass for 1-RTT audio.
        let early = store.resolve_ssrc_media(3001, 96).unwrap();
        assert_eq!((early.receiver_id, early.codec), (7, CodecId::Opus));
        assert!(store.resolve_ssrc_media(3001, 99).is_none());

        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 1,
                    is_snapshot: true,
                    participants: alloc::vec![
                        Participant {
                            participant_id: 10,
                            user_id: "bob".into(),
                            session_id: "bob".into(),
                            tracks: Some(TrackList {
                                tracks: alloc::vec![Track {
                                    track_id: 2,
                                    track_type: TrackType::Audio,
                                    encodings: alloc::vec![Encoding {
                                        codec: CodecId::Opus,
                                        payload_type: 111,
                                        rtx_payload_type: 112,
                                        red_payload_type: 63,
                                        ..Default::default()
                                    }],
                                    layers: alloc::vec![Layer {
                                        ssrc: 1001,
                                        rtx_ssrc: 1002,
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }],
                            }),
                            ..Default::default()
                        },
                        Participant {
                            participant_id: 11,
                            user_id: "carol".into(),
                            session_id: "carol".into(),
                            tracks: Some(TrackList {
                                tracks: alloc::vec![Track {
                                    track_id: 3,
                                    track_type: TrackType::Audio,
                                    ..Default::default()
                                }],
                            }),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                })
                .committed
        );

        let pri = store.resolve_ssrc_media(1001, 111).unwrap();
        assert_eq!(
            (pri.receiver_id, pri.is_rtx, pri.is_red, pri.codec),
            (5, false, false, CodecId::Opus)
        );
        let rtx = store.resolve_ssrc_media(1002, 112).unwrap();
        assert!(rtx.is_rtx && !rtx.is_red);
        // RTX SSRC must reject primary and RED payload types; primary SSRC must reject RTX PT.
        assert!(store.resolve_ssrc_media(1002, 111).is_none());
        assert!(store.resolve_ssrc_media(1002, 63).is_none());
        assert!(store.resolve_ssrc_media(1001, 112).is_none());
        let red = store.resolve_ssrc_media(1001, 63).unwrap();
        assert!(red.is_red && !red.is_rtx);
        // Unlisted PT rejected when explicit encodings exist.
        assert!(store.resolve_ssrc_media(1001, 96).is_none());
        // Empty encodings on Audio track accepts canonical SFU PT 96 and 111 only.
        assert_eq!(
            store.resolve_ssrc_media(2001, 96).unwrap().codec,
            CodecId::Opus
        );
        assert_eq!(
            store.resolve_ssrc_media(2001, 111).unwrap().codec,
            CodecId::Opus
        );
        assert!(store.resolve_ssrc_media(2001, 98).is_none());
    }

    #[test]
    fn resolve_ssrc_media_allows_pcmu_pt_zero_and_session_index_tracks_mutations() {
        use crate::proto::{Encoding, Layer, TrackList};

        let mut store = CallStateStore::new();
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 1,
                    is_snapshot: true,
                    participants: alloc::vec![Participant {
                        participant_id: 10,
                        user_id: "alice".into(),
                        session_id: "sess-alice-1".into(),
                        tracks: Some(TrackList {
                            tracks: alloc::vec![Track {
                                track_id: 1,
                                track_type: TrackType::Audio,
                                encodings: alloc::vec![Encoding {
                                    codec: CodecId::Pcmu,
                                    payload_type: 0,
                                    ..Default::default()
                                }],
                                layers: alloc::vec![Layer {
                                    ssrc: 4444,
                                    ..Default::default()
                                }],
                                ..Default::default()
                            }],
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        let r = store.resolve_ssrc_media(4444, 0).unwrap();
        assert_eq!((r.codec, r.payload_type), (CodecId::Pcmu, 0));
        assert_eq!(
            store
                .participant_by_session("sess-alice-1")
                .unwrap()
                .participant_id,
            10
        );
        // Update session_id in place.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![Participant {
                        participant_id: 10,
                        user_id: "alice".into(),
                        session_id: "sess-alice-2".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        assert!(store.participant_by_session("sess-alice-1").is_none());
        assert_eq!(
            store
                .participant_by_session("sess-alice-2")
                .unwrap()
                .participant_id,
            10
        );
        // Remove participant.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 3,
                    removed_participant_ids: alloc::vec![10],
                    ..Default::default()
                })
                .committed
        );
        assert!(store.participant_by_session("sess-alice-2").is_none());
    }

    #[test]
    fn adversarial_epoch_switches_chunk_drops_and_inbound_churn_invariants() {
        use crate::proto::{Encoding, Layer, TrackList};

        fn assert_invariants(store: &CallStateStore, known_ssrcs: &[u32], known_pts: &[u8]) {
            assert!(store.by_id.len() <= MAX_TRACKED_PARTICIPANTS);
            assert!(store.inbound.len() <= MAX_TRACKED_RECEIVERS);

            // by_id strictly sorted and valid IDs.
            let mut non_empty_sessions = 0usize;
            for (i, p) in store.by_id.iter().enumerate() {
                assert!(p.participant_id >= 1);
                if i > 0 {
                    assert!(store.by_id[i - 1].participant_id < p.participant_id);
                }
                if !p.session_id.is_empty() {
                    non_empty_sessions += 1;
                    let found = store.participant_by_session(&p.session_id);
                    assert!(
                        found.is_some(),
                        "session {} for participant {} missing from by_session",
                        p.session_id,
                        p.participant_id
                    );
                    assert_eq!(found.unwrap().session_id, p.session_id);
                }
            }

            // by_session sorted by hash and matches non-empty session count exactly.
            assert_eq!(store.by_session.len(), non_empty_sessions);
            for i in 1..store.by_session.len() {
                assert!(store.by_session[i - 1].0 <= store.by_session[i].0);
            }
            for &(_, pid) in &store.by_session {
                assert!(store.participant(pid).is_some());
            }

            // inbound strictly sorted by receiver_id, no zero receiver_id.
            for (i, tr) in store.inbound.iter().enumerate() {
                assert!(tr.receiver_id != 0);
                if i > 0 {
                    assert!(store.inbound[i - 1].receiver_id < tr.receiver_id);
                }
                assert_eq!(store.inbound_track(tr.receiver_id), Some(*tr));
            }

            // by_ssrc strictly sorted with unique non-zero SSRCs.
            for (i, &(ssrc, route)) in store.by_ssrc.iter().enumerate() {
                assert!(ssrc != 0);
                if i > 0 {
                    assert!(store.by_ssrc[i - 1].0 < ssrc);
                }
                assert_eq!(store.resolve_ssrc(ssrc), Some(route));
                if route.receiver_id != 0 {
                    assert!(store.inbound_track(route.receiver_id).is_some());
                }
            }
            assert_eq!(store.resolve_ssrc(0), None);
            assert_eq!(store.resolve_ssrc_media(0, 111), None);

            // resolve_ssrc_media agrees with resolve_ssrc for all probed SSRCs and PTs.
            for &ssrc in known_ssrcs {
                let raw = store.resolve_ssrc(ssrc);
                for &pt in known_pts {
                    let media = store.resolve_ssrc_media(ssrc, pt);
                    if let Some(m) = media {
                        let r = raw.expect(
                            "resolve_ssrc_media returned Some while resolve_ssrc returned None",
                        );
                        assert_eq!(m.participant_id, r.participant_id);
                        assert_eq!(m.track_id, r.track_id);
                        assert_eq!(m.receiver_id, r.receiver_id);
                        assert_eq!(m.layer_index, r.layer_index);
                        assert_eq!(m.payload_type, pt);
                    }
                }
            }
        }

        // First confirm descending (participant_id, track_id) inherited receivers collapse
        // deterministically with highest receiver_id winning (exercises O(R log R) sort+collapse).
        let mut desc = CallStateStore::new();
        let desc_parts: Vec<Participant> = (1..=32u32)
            .map(|pid| Participant {
                participant_id: pid,
                user_id: alloc::format!("u{pid}"),
                session_id: alloc::format!("s{pid}"),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 1,
                        track_type: TrackType::Audio,
                        layers: vec![Layer {
                            ssrc: 50_000 + pid,
                            rtx_ssrc: 60_000 + pid,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            })
            .collect();
        assert!(desc.apply(snap_chunk(1, 1, 0, false, desc_parts)).committed);
        let desc_in: Vec<InboundTrack> = (1..=64u32)
            .map(|rx| {
                // Reverse (participant_id, track_id) ordering as receiver_id increases.
                let pid = 32 - ((rx - 1) % 32);
                InboundTrack {
                    receiver_id: rx,
                    participant_id: pid,
                    track_id: 1,
                    ssrc: 0,
                    rtx_ssrc: 0,
                    paused: false,
                }
            })
            .collect();
        desc.apply_inbound_tracks(
            1,
            Some(&InboundTracks {
                is_snapshot: true,
                tracks: desc_in,
                removed_receiver_ids: vec![],
            }),
        );
        for pid in 1..=32u32 {
            // Each pid appears at rx = (32 - pid + 1) and rx + 32; highest wins.
            let expected_rx = (32 - pid + 1) + 32;
            assert_eq!(
                desc.resolve_ssrc(50_000 + pid).unwrap().receiver_id,
                expected_rx
            );
            assert_eq!(
                desc.resolve_ssrc(60_000 + pid).unwrap().receiver_id,
                expected_rx
            );
        }

        // Seeded xorshift simulation with interleaved epoch switches, chunk drops, and slot churn.
        let mut store = CallStateStore::new();
        let mut state: u64 = 0xd1b5_4a32_d192_ed03;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let known_ssrcs: Vec<u32> = (0..24u32).map(|i| 10_000 + i).collect();
        let known_pts: [u8; 4] = [0, 63, 96, 111];
        let mut epoch = 1u32;
        let mut ver = 1u32;
        let mut sess_gen = 1u32;

        for step in 0..400usize {
            let op = next() % 10;
            match op {
                // Full snapshot (single or multi-chunk, sometimes with dropped middle chunk).
                0..=2 => {
                    if op == 0 && (next() % 3 == 0) {
                        epoch = epoch.wrapping_add(1).max(1);
                        ver = 1;
                    } else {
                        ver = ver.wrapping_add(1);
                    }
                    let count = (next() as usize % 8) + 1;
                    let mut parts = Vec::with_capacity(count);
                    let mut used = BTreeSet::new();
                    for _ in 0..count {
                        let pid = (next() as u32 % 16) + 1;
                        if !used.insert(pid) {
                            continue;
                        }
                        let ssrc = known_ssrcs[next() as usize % known_ssrcs.len()];
                        let rtx = known_ssrcs[next() as usize % known_ssrcs.len()];
                        let tracks = match next() % 3 {
                            0 => None,
                            1 => Some(TrackList::default()),
                            _ => Some(TrackList {
                                tracks: vec![Track {
                                    track_id: (next() as u32 % 3) + 1,
                                    track_type: TrackType::Audio,
                                    encodings: if next() & 1 == 0 {
                                        vec![Encoding {
                                            codec: CodecId::Opus,
                                            payload_type: 111,
                                            rtx_payload_type: 96,
                                            red_payload_type: 63,
                                            ..Default::default()
                                        }]
                                    } else {
                                        vec![Encoding {
                                            codec: CodecId::Pcmu,
                                            payload_type: 0,
                                            ..Default::default()
                                        }]
                                    },
                                    layers: vec![Layer {
                                        ssrc,
                                        rtx_ssrc: if rtx != ssrc { rtx } else { 0 },
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }],
                            }),
                        };
                        parts.push(Participant {
                            participant_id: pid,
                            user_id: alloc::format!("u-{pid}"),
                            session_id: alloc::format!("sess-{pid}-{}", next() % 5),
                            tracks,
                            ..Default::default()
                        });
                    }
                    if op == 1 && parts.len() >= 2 {
                        let mid = parts.len() / 2;
                        let second = parts.split_off(mid);
                        let _ = store.apply_with_delta(
                            snap_chunk(epoch, ver, 0, true, parts),
                            step % 2 == 0,
                        );
                        if next() % 4 == 0 {
                            // Drop chunk 1 and feed chunk 2 to force ResyncNeeded.
                            let _ = store.apply_with_delta(
                                snap_chunk(epoch, ver, 2, false, second),
                                step % 2 == 0,
                            );
                        } else {
                            let _ = store.apply_with_delta(
                                snap_chunk(epoch, ver, 1, false, second),
                                step % 2 == 0,
                            );
                        }
                    } else {
                        let _ = store.apply_with_delta(
                            snap_chunk(epoch, ver, 0, false, parts),
                            step % 2 == 0,
                        );
                    }
                }
                // Delta with removals, full upserts, session_id swaps, and patches.
                3..=5 => {
                    ver = ver.wrapping_add(1);
                    let mut removed = Vec::new();
                    let mut parts = Vec::new();
                    if next() & 1 == 0 {
                        removed.push((next() as u32 % 16) + 1);
                    }
                    let pid = (next() as u32 % 16) + 1;
                    match next() % 3 {
                        0 => parts.push(Participant {
                            participant_id: pid,
                            user_id: alloc::format!("u-{pid}"),
                            session_id: alloc::format!("sess-{pid}-{}", next() % 7),
                            tracks: Some(TrackList {
                                tracks: vec![Track {
                                    track_id: (next() as u32 % 3) + 1,
                                    track_type: TrackType::Audio,
                                    layers: vec![Layer {
                                        ssrc: known_ssrcs[next() as usize % known_ssrcs.len()],
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }],
                            }),
                            ..Default::default()
                        }),
                        1 => parts.push(Participant {
                            participant_id: pid,
                            backstage: next() & 1 == 0,
                            tracks: Some(TrackList::default()),
                            ..Default::default()
                        }),
                        _ => parts.push(Participant {
                            participant_id: pid,
                            backstage: next() & 1 == 0,
                            ..Default::default()
                        }),
                    }
                    let _ = store.apply_with_delta(
                        CallState {
                            epoch,
                            version: ver,
                            is_snapshot: false,
                            chunk_index: 0,
                            more_chunks: false,
                            removed_participant_ids: removed,
                            participants: parts,
                            ..Default::default()
                        },
                        step % 3 == 0,
                    );
                }
                // Inbound track churn (snapshot/delta, explicit/inherited SSRCs, remaps, removals).
                6..=8 => {
                    let is_snap = next() % 4 == 0;
                    let n = (next() as usize % 6) + 1;
                    let mut tracks = Vec::with_capacity(n);
                    for _ in 0..n {
                        let rx = (next() as u32 % 12) + 1;
                        let unbind = next() % 5 == 0;
                        let inherit = next() % 2 == 0;
                        tracks.push(InboundTrack {
                            receiver_id: rx,
                            participant_id: if unbind { 0 } else { (next() as u32 % 16) + 1 },
                            track_id: if unbind { 0 } else { (next() as u32 % 3) + 1 },
                            paused: next() & 1 == 0,
                            ssrc: if unbind || inherit {
                                0
                            } else {
                                known_ssrcs[next() as usize % known_ssrcs.len()]
                            },
                            rtx_ssrc: if unbind || inherit || next() & 1 == 0 {
                                0
                            } else {
                                known_ssrcs[next() as usize % known_ssrcs.len()]
                            },
                        });
                    }
                    let rm = if next() & 1 == 0 {
                        vec![(next() as u32 % 12) + 1]
                    } else {
                        vec![]
                    };
                    let ep = if next() % 5 == 0 { epoch } else { 0 };
                    store.apply_inbound_tracks(
                        ep,
                        Some(&InboundTracks {
                            is_snapshot: is_snap,
                            tracks,
                            removed_receiver_ids: rm,
                        }),
                    );
                }
                // Attached session change / epoch jump.
                _ => {
                    if next() & 1 == 0 {
                        epoch = epoch.wrapping_add(1).max(1);
                        ver = 0;
                    } else {
                        sess_gen = sess_gen.wrapping_add(1);
                    }
                    let sid = alloc::format!("local-sess-{sess_gen}");
                    store.apply_attached_session(&sid, epoch, None);
                }
            }
            assert_invariants(&store, &known_ssrcs, &known_pts);
        }
    }

    #[test]
    fn truncated_recomputed_per_sequence_and_cap_rejects_identityless_patch() {
        let mut store = CallStateStore::new();
        let mut full = CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            truncated: true,
            chunk_index: 0,
            more_chunks: false,
            participants: Vec::with_capacity(MAX_TRACKED_PARTICIPANTS),
            ..Default::default()
        };
        for id in 1..=(MAX_TRACKED_PARTICIPANTS as u32) {
            full.participants.push(Participant {
                participant_id: id,
                user_id: alloc::format!("u{id}"),
                session_id: alloc::format!("s{id}"),
                ..Default::default()
            });
        }
        assert!(store.apply(full).committed);
        assert!(store.snapshot().truncated);

        // Non-truncated delta clears truncated when no record is discarded.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    truncated: false,
                    ..Default::default()
                })
                .committed
        );
        assert!(!store.snapshot().truncated);

        // Multi-chunk delta at cap: chunk 0 adds pid 20000 (skipped due to cap),
        // chunk 1 removes pid 1 (freeing a slot) and patches pid 20000 (no identity).
        let c0 = CallState {
            epoch: 1,
            version: 3,
            chunk_index: 0,
            more_chunks: true,
            participants: vec![Participant {
                participant_id: 20_000,
                user_id: "u20000".into(),
                session_id: "s20000".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let c1 = CallState {
            epoch: 1,
            version: 3,
            chunk_index: 1,
            more_chunks: false,
            removed_participant_ids: vec![1],
            participants: vec![Participant {
                participant_id: 20_000,
                backstage: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(!store.apply(c0).committed);
        assert!(store.apply(c1).committed);
        assert!(store.participant(20_000).is_none());
        assert!(store.snapshot().truncated);
    }
}
