//! Shared `#![no_std]` Signal v2 client policy, validation, and subscription intent tracking.
//!
//! Used identically by the async Tokio [`crate::client::Client`] and the sans-IO
//! [`crate::engine::SignalEngine`] so validation limits, `Attach.subscribe` semantics,
//! cross-epoch `session_id` remapping, and 1-RTT reconciliation never diverge.

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use crate::fsm::parse_connector_target;
use crate::proto::{
    CodecId, SessionUpdate, SfuRequest, Subscribe, Track, TrackSubscription, TrackType,
    MAX_ENCODINGS_PER_TRACK, MAX_LAYERS_PER_TRACK, MAX_SUBSCRIPTIONS, MAX_TRACKS_PER_LIST,
};
use crate::state::{CallStateStore, ParticipantView};
use crate::{SignalError, MAX_MESSAGE_BYTES, WS_PATH};

/// Maximum length of an encoding `fmtp` string in a published track.
pub const MAX_FMTP_LEN: usize = 256;
/// Maximum length of a layer or subscription `rid` string.
pub const MAX_RID_LEN: usize = 16;
/// Maximum length of a subscription `session_id` string.
pub const MAX_SESSION_ID_LEN: usize = 256;
/// Reserved headroom for `Attach` metadata around serialized `active_tracks`.
pub const MAX_ATTACH_OVERHEAD_MARGIN: usize = 1024;
/// Maximum serialized byte budget for `Publish.tracks` / `Attach.active_tracks`.
pub const MAX_PUBLISH_TRACKS_BYTES: usize = 3584;
/// Lifetime of an idle preconnected transport link before it is closed cleanly.
/// Kept safely inside the SFU's 5000 ms pre-Attach idle timeout.
pub const PRECONNECT_TTL_MS: u64 = 3_500;
/// Duration form of [`PRECONNECT_TTL_MS`].
pub const PRECONNECT_TTL: Duration = Duration::from_millis(PRECONNECT_TTL_MS);

/// Committed attachment metadata delivered when a link attaches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachedInfo {
    pub session_id: String,
    pub self_participant_id: u32,
    pub epoch: u32,
    pub started_at_unix: u32,
    pub e2ee_enabled: bool,
    pub generation: u32,
    pub url: String,
    pub transport: &'static str,
    pub media_capable: bool,
    pub session_update: Option<SessionUpdate>,
}

/// Returns `true` when `a` and `b` parse to valid targets with the same ASCII-folded host.
pub fn same_host(a: &str, b: &str) -> bool {
    let (Ok(pa), Ok(pb)) = (
        parse_connector_target(a, WS_PATH),
        parse_connector_target(b, WS_PATH),
    ) else {
        return false;
    };
    pa.host.eq_ignore_ascii_case(&pb.host)
}

/// Validate a declarative `Publish` track list against SFU structural and size limits.
pub fn validate_publish_tracks(
    tracks: &[Track],
    call_cid: &str,
    unified_session_id: &str,
    codecs: &[CodecId],
) -> Result<(), SignalError> {
    if tracks.len() > MAX_TRACKS_PER_LIST {
        return Err(SignalError::Invalid("too many tracks"));
    }
    let mut seen_tracks = Vec::with_capacity(tracks.len());
    let mut seen_ssrcs = Vec::new();
    for tr in tracks {
        if tr.track_id == 0 {
            return Err(SignalError::Invalid("zero track_id"));
        }
        if seen_tracks.contains(&tr.track_id) {
            return Err(SignalError::Invalid("duplicate track_id"));
        }
        seen_tracks.push(tr.track_id);
        if tr.encodings.len() > MAX_ENCODINGS_PER_TRACK {
            return Err(SignalError::Invalid("too many track encodings"));
        }
        if tr.layers.len() > MAX_LAYERS_PER_TRACK {
            return Err(SignalError::Invalid("too many track layers"));
        }
        let mut seen_pts = Vec::new();
        let mut seen_rids: Vec<&str> = Vec::new();
        for enc in &tr.encodings {
            if enc.payload_type > 127 || enc.rtx_payload_type > 127 || enc.red_payload_type > 127 {
                return Err(SignalError::Invalid("payload_type exceeds 127"));
            }
            if enc.rtx_payload_type != 0 && enc.rtx_payload_type == enc.payload_type {
                return Err(SignalError::Invalid(
                    "rtx_payload_type collides with payload_type",
                ));
            }
            if enc.red_payload_type != 0 && enc.red_payload_type == enc.payload_type {
                return Err(SignalError::Invalid(
                    "red_payload_type collides with payload_type",
                ));
            }
            if enc.rtx_payload_type != 0 && enc.rtx_payload_type == enc.red_payload_type {
                return Err(SignalError::Invalid(
                    "rtx_payload_type collides with red_payload_type",
                ));
            }
            for pt in [enc.payload_type, enc.rtx_payload_type, enc.red_payload_type] {
                if pt != 0 {
                    if seen_pts.contains(&pt) {
                        return Err(SignalError::Invalid("duplicate payload_type in track"));
                    }
                    seen_pts.push(pt);
                }
            }
            if enc.fmtp.len() > MAX_FMTP_LEN {
                return Err(SignalError::Invalid("encoding fmtp too long"));
            }
        }
        for layer in &tr.layers {
            if layer.ssrc != 0 {
                if seen_ssrcs.contains(&layer.ssrc) {
                    return Err(SignalError::Invalid("duplicate ssrc"));
                }
                seen_ssrcs.push(layer.ssrc);
            }
            if layer.rtx_ssrc != 0 {
                if seen_ssrcs.contains(&layer.rtx_ssrc) {
                    return Err(SignalError::Invalid("duplicate rtx_ssrc"));
                }
                seen_ssrcs.push(layer.rtx_ssrc);
            }
            if layer.rid.len() > MAX_RID_LEN {
                return Err(SignalError::Invalid("layer rid too long"));
            }
            if !layer.rid.is_empty() {
                if seen_rids.contains(&layer.rid.as_str()) {
                    return Err(SignalError::Invalid("duplicate layer rid in track"));
                }
                seen_rids.push(layer.rid.as_str());
            }
        }
    }
    let mut scratch = Vec::with_capacity(256);
    SfuRequest::encode_publish_frame_into(tracks, &mut scratch)?;
    // encode_publish_frame_into prefixes the raw protobuf body with FRAME_PUBLISH (1 byte).
    let publish_bytes = scratch.len().saturating_sub(1);
    if publish_bytes > MAX_PUBLISH_TRACKS_BYTES {
        return Err(SignalError::Invalid("publish tracks exceed size budget"));
    }
    let attach_overhead = MAX_ATTACH_OVERHEAD_MARGIN
        .saturating_add(call_cid.len())
        .saturating_add(unified_session_id.len())
        .saturating_add(codecs.len() * 10);
    if scratch.len().saturating_add(attach_overhead) > MAX_MESSAGE_BYTES {
        return Err(SignalError::InvalidFrameLength(scratch.len()));
    }
    Ok(())
}

/// Validate a declarative `Subscribe` list against SFU structural and frame-size limits.
pub fn validate_subscriptions(subs: &[TrackSubscription]) -> Result<(), SignalError> {
    if subs.len() > MAX_SUBSCRIPTIONS {
        return Err(SignalError::Invalid("too many subscriptions"));
    }
    for sub in subs {
        if sub.participant_id == 0 && sub.session_id.is_empty() {
            return Err(SignalError::Invalid(
                "subscription requires participant_id or session_id",
            ));
        }
        if sub.track_id == 0 && sub.track_type == TrackType::Unspecified {
            return Err(SignalError::Invalid(
                "subscription requires track_id or track_type",
            ));
        }
        if sub.session_id.len() > MAX_SESSION_ID_LEN {
            return Err(SignalError::Invalid("subscription session_id too long"));
        }
        if sub.rid.len() > MAX_RID_LEN {
            return Err(SignalError::Invalid("subscription rid too long"));
        }
    }
    let mut scratch = Vec::with_capacity(256);
    SfuRequest::encode_subscribe_frame_into(subs, &mut scratch)?;
    Ok(())
}

/// Look up a participant track's [`TrackType`] from `store`.
pub fn lookup_track_type(store: &CallStateStore, participant_id: u32, track_id: u32) -> TrackType {
    if participant_id == 0 || track_id == 0 {
        return TrackType::Unspecified;
    }
    store
        .participant(participant_id)
        .and_then(|p| {
            p.tracks
                .as_ref()
                .and_then(|tl| tl.iter().find(|t| t.track_id == track_id))
                .map(|t| t.track_type)
        })
        .unwrap_or(TrackType::Unspecified)
}

/// Resolve `(desired_track_id, desired_track_type)` on `p`.
///
/// Prefers exact `track_id` match and falls back to `track_type`. When `p.tracks`
/// is `None` (no track list delivered yet or cleared to empty), returns `(0, desired_track_type)`
/// when `desired_track_type` is specified so cleared tracks stay unresolved; otherwise
/// preserves a non-zero `desired_track_id`.
/// When `p.tracks` is `Some` and contains no matching track, returns `(0, desired_track_type)`
/// so missing tracks remain unresolved rather than falsely bound.
pub fn resolve_track_on_participant(
    p: &ParticipantView,
    desired_track_id: u32,
    desired_track_type: TrackType,
) -> (u32, TrackType) {
    if let Some(tl) = p.tracks.as_ref() {
        if desired_track_id != 0 {
            if let Some(t) = tl.iter().find(|t| {
                t.track_id == desired_track_id
                    && (desired_track_type == TrackType::Unspecified
                        || t.track_type == desired_track_type)
            }) {
                let tt = if desired_track_type != TrackType::Unspecified {
                    desired_track_type
                } else {
                    t.track_type
                };
                return (t.track_id, tt);
            }
        }
        if desired_track_type != TrackType::Unspecified {
            if let Some(t) = tl.iter().find(|t| t.track_type == desired_track_type) {
                return (t.track_id, desired_track_type);
            }
        }
        return (0, desired_track_type);
    }
    if desired_track_type != TrackType::Unspecified {
        return (0, desired_track_type);
    }
    (desired_track_id, desired_track_type)
}

/// Zero-alloc check whether every entry in `subs` is bound in `store`'s `InboundTracks`.
pub fn all_bound_in_inbound(store: &CallStateStore, subs: &[TrackSubscription]) -> bool {
    if subs.is_empty() {
        return store.inbound_tracks_empty();
    }
    subs.iter()
        .all(|s| store.has_inbound_track(s.participant_id, s.track_id))
}

#[derive(Debug, Clone)]
struct DesiredSub {
    session_id: String,
    track_type: TrackType,
    /// Originating epoch for numeric-only intents (0 when session_id-backed or pre-epoch).
    origin_epoch: u32,
    sub: TrackSubscription,
}

impl DesiredSub {
    fn unresolved(&self) -> Self {
        let mut sub = self.sub.clone();
        sub.participant_id = 0;
        if self.track_type != TrackType::Unspecified {
            sub.track_id = 0;
        }
        sub.session_id = String::new();
        sub.track_type = TrackType::Unspecified;
        Self {
            session_id: self.session_id.clone(),
            track_type: self.track_type,
            origin_epoch: 0,
            sub,
        }
    }
}

/// Unified declarative subscription intent tracker shared by [`crate::client::Client`]
/// and [`crate::engine::SignalEngine`].
///
/// Preserves unresolved `session_id` intents across snapshots and epoch changes so
/// late-arriving publishers survive and migrate in 1-RTT, tracks `origin_epoch` per
/// numeric-only intent so stale numeric IDs never resurrect across epochs, strips
/// `Attach`-only fields on mid-call wire `Subscribe`, and suppresses redundant
/// follow-up `Subscribe` frames.
#[derive(Debug, Default)]
pub struct SubscriptionTracker {
    subs: Vec<TrackSubscription>,
    intents: Vec<DesiredSub>,
    subs_rev: u64,
    user_subs_rev: u64,
    last_attached_subs_rev: u64,
    last_attach_sent_subs: bool,
    subs_set: bool,
    subs_epoch: u32,
    pending_sub_remap: bool,
    last_sent_wire_subs: Option<Vec<TrackSubscription>>,
}

impl SubscriptionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_pending_remap(&self) -> bool {
        self.pending_sub_remap
    }

    pub fn subs_rev(&self) -> u64 {
        self.subs_rev
    }

    pub fn user_subs_rev(&self) -> u64 {
        self.user_subs_rev
    }

    pub fn subs_epoch(&self) -> u32 {
        self.subs_epoch
    }

    pub fn wire_subs(&self) -> &[TrackSubscription] {
        &self.subs
    }

    pub fn last_attach_sent_subs(&self) -> bool {
        self.last_attach_sent_subs
    }

    pub fn last_attached_subs_rev(&self) -> u64 {
        self.last_attached_subs_rev
    }

    /// Record a committed `Attached` event and whether epoch/session identity changed.
    pub fn note_attached(
        &mut self,
        epoch_changed: bool,
        session_changed: bool,
        attach_sent_subs: bool,
        attach_subs_rev: u64,
    ) {
        self.last_attach_sent_subs = attach_sent_subs;
        self.last_attached_subs_rev = attach_subs_rev;
        if (epoch_changed || session_changed) && self.subs_set {
            self.pending_sub_remap = true;
            self.last_sent_wire_subs = None;
        }
    }

    /// Record the exact compact wire `Subscribe` entries last transmitted on the active link.
    pub fn note_subscribe_sent(&mut self, sent: &[TrackSubscription]) {
        self.last_sent_wire_subs = Some(sent.to_vec());
    }

    /// Clear last-sent tracking when attaching a new link so fresh links reconcile cleanly.
    pub fn reset_link_sent(&mut self) {
        self.last_sent_wire_subs = None;
    }

    /// Replace the declarative desired subscription set. Caller must validate first via
    /// [`validate_subscriptions`]. Returns `true` when sending on the wire must be deferred
    /// until the next snapshot/delta resolves pending intents.
    pub fn set_desired(
        &mut self,
        subscriptions: Vec<TrackSubscription>,
        store: &CallStateStore,
    ) -> bool {
        let ep = store.epoch();
        let has_snap = store.has_snapshot();
        let resync = store.needs_resync();
        let in_cross_epoch_gap = self.pending_sub_remap
            || (self.subs_set && self.subs_epoch != 0 && ep != self.subs_epoch);

        let mut intents = Vec::with_capacity(subscriptions.len());
        let mut wire_subs = Vec::with_capacity(subscriptions.len());

        for sub in &subscriptions {
            let prev_match = if in_cross_epoch_gap && sub.participant_id != 0 {
                self.intents
                    .iter()
                    .find(|prev| {
                        prev.sub.participant_id == sub.participant_id
                            && prev.sub.track_id == sub.track_id
                            && !prev.session_id.is_empty()
                    })
                    .or_else(|| {
                        self.intents.iter().find(|prev| {
                            prev.sub.participant_id == sub.participant_id
                                && !prev.session_id.is_empty()
                        })
                    })
            } else {
                None
            };

            let session_id = if !sub.session_id.is_empty() {
                sub.session_id.clone()
            } else if has_snap && !resync {
                store
                    .participant(sub.participant_id)
                    .map(|p| p.session_id.clone())
                    .or_else(|| prev_match.map(|p| p.session_id.clone()))
                    .unwrap_or_default()
            } else if let Some(prev) = prev_match {
                prev.session_id.clone()
            } else {
                store
                    .participant(sub.participant_id)
                    .map(|p| p.session_id.clone())
                    .unwrap_or_default()
            };

            let mut track_type = if sub.track_type != TrackType::Unspecified {
                sub.track_type
            } else if has_snap && !resync {
                let tt = lookup_track_type(store, sub.participant_id, sub.track_id);
                if tt != TrackType::Unspecified {
                    tt
                } else {
                    prev_match.map_or(TrackType::Unspecified, |p| p.track_type)
                }
            } else if let Some(prev) = prev_match {
                prev.track_type
            } else {
                lookup_track_type(store, sub.participant_id, sub.track_id)
            };

            let mut resolved_pid = sub.participant_id;
            let mut resolved_tid = sub.track_id;
            let pid_session_conflict = has_snap
                && !resync
                && !sub.session_id.is_empty()
                && resolved_pid != 0
                && store
                    .participant(resolved_pid)
                    .is_none_or(|p| p.session_id != sub.session_id);
            if pid_session_conflict {
                resolved_pid = 0;
                if track_type != TrackType::Unspecified {
                    resolved_tid = 0;
                }
            }
            if has_snap && !resync && !session_id.is_empty() && resolved_pid == 0 {
                if let Some(p) = store.participant_by_session(&session_id) {
                    let (tid, tt) = resolve_track_on_participant(&p, resolved_tid, track_type);
                    if tid != 0 {
                        resolved_pid = p.participant_id;
                        resolved_tid = tid;
                        track_type = tt;
                    }
                }
            } else if has_snap
                && !resync
                && resolved_pid != 0
                && resolved_tid == 0
                && track_type != TrackType::Unspecified
            {
                if let Some(p) = store.participant(resolved_pid) {
                    let (tid, tt) = resolve_track_on_participant(&p, 0, track_type);
                    if tid != 0 {
                        resolved_tid = tid;
                        track_type = tt;
                    }
                }
            } else if in_cross_epoch_gap && !session_id.is_empty() && has_snap && !resync {
                if let Some(p) = store.participant_by_session(&session_id) {
                    let (tid, tt) = resolve_track_on_participant(&p, resolved_tid, track_type);
                    if tid != 0 {
                        resolved_pid = p.participant_id;
                        resolved_tid = tid;
                        track_type = tt;
                    } else {
                        resolved_pid = 0;
                    }
                } else {
                    resolved_pid = 0;
                    if track_type != TrackType::Unspecified {
                        resolved_tid = 0;
                    }
                }
            }

            let compact = TrackSubscription {
                participant_id: resolved_pid,
                track_id: resolved_tid,
                rid: sub.rid.clone(),
                width: sub.width,
                height: sub.height,
                max_fps: sub.max_fps,
                session_id: String::new(),
                track_type: TrackType::Unspecified,
            };
            if resolved_pid != 0 && resolved_tid != 0 {
                wire_subs.push(compact.clone());
            }
            let origin_epoch = if session_id.is_empty() { ep } else { 0 };
            intents.push(DesiredSub {
                session_id,
                track_type,
                origin_epoch,
                sub: compact,
            });
        }

        let snapshot_valid = has_snap && !resync && ep != 0;
        let has_unresolved = !subscriptions.is_empty() && wire_subs.len() < subscriptions.len();
        let cross_epoch_defer = in_cross_epoch_gap && !subscriptions.is_empty() && !snapshot_valid;
        let has_active_subs = !self.subs.is_empty() || !store.inbound_tracks_empty();
        let defer = cross_epoch_defer
            || (has_unresolved && (!snapshot_valid || (wire_subs.is_empty() && !has_active_subs)));

        self.subs = wire_subs;
        self.intents = intents;
        self.subs_rev += 1;
        self.user_subs_rev += 1;
        self.subs_set = true;
        self.last_sent_wire_subs = None;
        if defer {
            self.pending_sub_remap = true;
        } else {
            self.subs_epoch = ep;
            self.pending_sub_remap = false;
        }
        defer
    }

    /// Reconcile intents against a freshly committed `CallStateStore` snapshot or delta.
    ///
    /// Returns `true` when resolved wire subscriptions may need transmission (caller should
    /// check [`Self::should_send_followup_subscribe`]).
    pub fn remap_on_commit(
        &mut self,
        store: &CallStateStore,
        epoch_changed: bool,
        new_epoch: u32,
    ) -> bool {
        if !self.subs_set {
            return false;
        }
        if !(epoch_changed || self.pending_sub_remap) {
            let needs_backfill = self.intents.iter().any(|i| {
                i.session_id.is_empty()
                    || (i.track_type == TrackType::Unspecified && i.sub.track_id != 0)
            });
            let needs_resolve = self.intents.iter().any(|i| {
                (!i.session_id.is_empty()
                    && (i.sub.participant_id == 0
                        || i.sub.track_id == 0
                        || i.track_type != TrackType::Unspecified
                        || store
                            .participant_by_session(&i.session_id)
                            .is_none_or(|p| p.participant_id != i.sub.participant_id)))
                    || (i.sub.participant_id != 0
                        && i.sub.track_id == 0
                        && i.track_type != TrackType::Unspecified)
            });
            if !needs_backfill && !needs_resolve {
                return false;
            }
            if store.epoch() != new_epoch {
                return false;
            }
            let can_resolve = needs_resolve && store.has_snapshot() && !store.needs_resync();
            let mut changed = false;
            let mut resolved_changed = false;
            let mut next_intents = Vec::with_capacity(self.intents.len());
            for intent in &self.intents {
                let mut session_id = intent.session_id.clone();
                let mut track_type = intent.track_type;
                let mut origin_epoch = intent.origin_epoch;
                let mut sub = intent.sub.clone();
                if session_id.is_empty() {
                    if let Some(p) = store.participant(sub.participant_id) {
                        if !p.session_id.is_empty() {
                            session_id = p.session_id.clone();
                            origin_epoch = 0;
                            changed = true;
                        }
                    }
                }
                if track_type == TrackType::Unspecified && sub.track_id != 0 {
                    let tt = lookup_track_type(store, sub.participant_id, sub.track_id);
                    if tt != TrackType::Unspecified {
                        track_type = tt;
                        changed = true;
                    }
                }
                if can_resolve && !session_id.is_empty() {
                    if sub.participant_id == 0 || sub.track_id == 0 {
                        if let Some(p) = store.participant_by_session(&session_id) {
                            let (resolved_track_id, resolved_track_type) =
                                resolve_track_on_participant(&p, sub.track_id, track_type);
                            if resolved_track_id != 0 {
                                sub.participant_id = p.participant_id;
                                sub.track_id = resolved_track_id;
                                sub.session_id = String::new();
                                sub.track_type = TrackType::Unspecified;
                                track_type = resolved_track_type;
                                origin_epoch = 0;
                                changed = true;
                                resolved_changed = true;
                            }
                        }
                    } else if let Some(p) = store.participant_by_session(&session_id) {
                        if p.participant_id != sub.participant_id {
                            let (new_tid, new_tt) =
                                resolve_track_on_participant(&p, sub.track_id, track_type);
                            sub.participant_id = p.participant_id;
                            sub.track_id = new_tid;
                            track_type = new_tt;
                            changed = true;
                            resolved_changed = true;
                        } else if track_type != TrackType::Unspecified {
                            // Same-epoch camera/track replacement or unpublish: if the bound
                            // track_id disappeared from the publisher's TrackList (including when
                            // cleared to empty/None), rebind to the replacement track of the same
                            // track_type (or park track_id = 0 until republished).
                            let tracks = p.tracks.as_deref().unwrap_or(&[]);
                            if !tracks
                                .iter()
                                .any(|t| t.track_id == sub.track_id && t.track_type == track_type)
                            {
                                let (new_tid, new_tt) =
                                    resolve_track_on_participant(&p, 0, track_type);
                                if new_tid != 0 {
                                    sub.participant_id = p.participant_id;
                                    sub.track_id = new_tid;
                                    track_type = new_tt;
                                } else {
                                    sub.track_id = 0;
                                }
                                changed = true;
                                resolved_changed = true;
                            }
                        }
                    } else {
                        sub.participant_id = 0;
                        if track_type != TrackType::Unspecified {
                            sub.track_id = 0;
                        }
                        changed = true;
                        resolved_changed = true;
                    }
                } else if can_resolve
                    && sub.participant_id != 0
                    && sub.track_id == 0
                    && track_type != TrackType::Unspecified
                {
                    if let Some(p) = store.participant(sub.participant_id) {
                        let (resolved_track_id, resolved_track_type) =
                            resolve_track_on_participant(&p, 0, track_type);
                        if resolved_track_id != 0 {
                            sub.track_id = resolved_track_id;
                            track_type = resolved_track_type;
                            if !p.session_id.is_empty() {
                                session_id = p.session_id.clone();
                                origin_epoch = 0;
                            }
                            changed = true;
                            resolved_changed = true;
                        }
                    }
                }
                next_intents.push(DesiredSub {
                    session_id,
                    track_type,
                    origin_epoch,
                    sub,
                });
            }
            if changed {
                if resolved_changed {
                    let next_subs: Vec<TrackSubscription> = next_intents
                        .iter()
                        .filter(|i| i.sub.participant_id != 0 && i.sub.track_id != 0)
                        .map(|i| i.sub.clone())
                        .collect();
                    if next_subs != self.subs {
                        self.last_sent_wire_subs = None;
                    }
                    self.subs = next_subs;
                    self.subs_epoch = new_epoch;
                }
                self.intents = next_intents;
                self.subs_rev += 1;
            }
            return resolved_changed;
        }

        if store.epoch() != new_epoch || !store.has_snapshot() || store.needs_resync() {
            return false;
        }
        let mut next_subs = Vec::new();
        let mut kept_intents = Vec::new();
        for intent in &self.intents {
            if intent.session_id.is_empty() {
                // Only preserve numeric-only intents when they originate in this exact epoch.
                if new_epoch != 0
                    && intent.origin_epoch == new_epoch
                    && intent.sub.participant_id != 0
                {
                    if intent.sub.track_id != 0 {
                        kept_intents.push(intent.clone());
                        next_subs.push(intent.sub.clone());
                    } else if intent.track_type != TrackType::Unspecified {
                        let mut resolved = intent.clone();
                        if let Some(p) = store.participant(intent.sub.participant_id) {
                            if !p.session_id.is_empty() {
                                resolved.session_id = p.session_id.clone();
                                resolved.origin_epoch = 0;
                            }
                            let (resolved_track_id, resolved_track_type) =
                                resolve_track_on_participant(&p, 0, intent.track_type);
                            if resolved_track_id != 0 {
                                resolved.sub.track_id = resolved_track_id;
                                resolved.track_type = resolved_track_type;
                                next_subs.push(resolved.sub.clone());
                            }
                        }
                        kept_intents.push(resolved);
                    }
                }
                continue;
            }
            let Some(p) = store.participant_by_session(&intent.session_id) else {
                // Preserve unresolved stable intent so late-arriving publishers and
                // subsequent Attach.subscribe frames keep it. Clear epoch-local pid.
                kept_intents.push(intent.unresolved());
                continue;
            };
            let (resolved_track_id, resolved_track_type) =
                resolve_track_on_participant(&p, intent.sub.track_id, intent.track_type);
            if resolved_track_id == 0 {
                kept_intents.push(intent.unresolved());
                continue;
            }
            // Compact mid-call Subscribe wire entry: epoch-local (participant_id, track_id).
            let s = TrackSubscription {
                participant_id: p.participant_id,
                track_id: resolved_track_id,
                rid: intent.sub.rid.clone(),
                width: intent.sub.width,
                height: intent.sub.height,
                max_fps: intent.sub.max_fps,
                session_id: String::new(),
                track_type: TrackType::Unspecified,
            };
            kept_intents.push(DesiredSub {
                session_id: intent.session_id.clone(),
                track_type: resolved_track_type,
                origin_epoch: 0,
                sub: s.clone(),
            });
            next_subs.push(s);
        }
        if epoch_changed || next_subs != self.subs {
            self.last_sent_wire_subs = None;
        }
        self.subs = next_subs;
        self.intents = kept_intents;
        self.subs_rev += 1;
        self.subs_epoch = new_epoch;
        self.pending_sub_remap = false;
        true
    }

    /// Build the optional `Attach.subscribe` payload for a new link attempt.
    /// Returns `(subscribe, user_subs_rev)`.
    pub fn build_attach_subscribe(&self, resume_epoch: u32) -> (Option<Subscribe>, u64) {
        if !self.subs_set {
            return (None, 0);
        }
        if self.intents.is_empty() {
            return (
                Some(Subscribe {
                    subscriptions: Vec::new(),
                }),
                self.user_subs_rev,
            );
        }
        let mut subscriptions = Vec::with_capacity(self.intents.len());
        for d in &self.intents {
            if !d.session_id.is_empty() {
                let mut s = d.sub.clone();
                // Never send an old numeric participant_id alongside session_id on Attach.
                s.participant_id = 0;
                s.session_id = d.session_id.clone();
                s.track_type = d.track_type;
                subscriptions.push(s);
            } else if resume_epoch != 0
                && d.origin_epoch == resume_epoch
                && d.sub.participant_id != 0
            {
                subscriptions.push(d.sub.clone());
            }
        }
        if subscriptions.is_empty() {
            return (None, 0);
        }
        (Some(Subscribe { subscriptions }), self.user_subs_rev)
    }

    /// Returns `true` when the caller should transmit `self.wire_subs()` as a mid-call
    /// `Subscribe` frame after a snapshot/delta commit.
    pub fn should_send_followup_subscribe(&self, store: &CallStateStore) -> bool {
        if !self.subs_set || self.pending_sub_remap {
            return false;
        }
        let already_bound = self.last_attach_sent_subs
            && self.last_attached_subs_rev == self.user_subs_rev
            && all_bound_in_inbound(store, &self.subs);
        if already_bound {
            return false;
        }
        let attach_subs_stale =
            self.last_attach_sent_subs && self.user_subs_rev != self.last_attached_subs_rev;
        if self.subs.is_empty() && store.inbound_tracks_empty() && !attach_subs_stale {
            return false;
        }
        if self.last_sent_wire_subs.as_deref() == Some(self.subs.as_slice()) {
            return false;
        }
        true
    }

    /// Returns `true` when `reconcile_desired` after `Attach` should transmit `self.wire_subs()`.
    pub fn should_send_after_attach(
        &self,
        store: &CallStateStore,
        attach_sent_subs: bool,
        attach_subs_rev: u64,
    ) -> bool {
        if !self.subs_set || self.pending_sub_remap {
            return false;
        }
        let already_bound = attach_sent_subs
            && self.user_subs_rev == attach_subs_rev
            && all_bound_in_inbound(store, &self.subs);
        if already_bound {
            return false;
        }
        let attach_subs_stale = attach_sent_subs && self.user_subs_rev != attach_subs_rev;
        if self.subs.is_empty() && store.inbound_tracks_empty() && !attach_subs_stale {
            return false;
        }
        if self.last_sent_wire_subs.as_deref() == Some(self.subs.as_slice()) {
            return false;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{CallState, InboundTrack, InboundTracks, Participant, TrackList};
    use alloc::vec;

    fn snap(epoch: u32, version: u32, participants: Vec<Participant>) -> CallState {
        CallState {
            epoch,
            version,
            is_snapshot: true,
            participants,
            ..Default::default()
        }
    }

    fn participant(pid: u32, session_id: &str, tracks: Option<Vec<Track>>) -> Participant {
        Participant {
            participant_id: pid,
            user_id: alloc::format!("user-{pid}"),
            session_id: session_id.into(),
            tracks: tracks.map(|t| TrackList { tracks: t }),
            ..Default::default()
        }
    }

    #[test]
    fn tracker_preserves_unresolved_session_intent_and_suppresses_duplicates() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();

        // Pre-join session-only intent defers wire send and builds Attach.subscribe.
        let defer = tr.set_desired(
            vec![TrackSubscription {
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                rid: "h".into(),
                ..Default::default()
            }],
            &store,
        );
        assert!(defer);
        let (att, rev) = tr.build_attach_subscribe(0);
        let att = att.expect("Attach.subscribe must carry session intent");
        assert_eq!(att.subscriptions.len(), 1);
        assert_eq!(att.subscriptions[0].participant_id, 0);
        assert_eq!(att.subscriptions[0].session_id, "sess-bob");

        // Snapshot without Bob preserves intent and suppresses empty Subscribe.
        tr.note_attached(false, false, true, rev);
        assert!(store.apply(snap(1, 1, vec![])).committed);
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(!tr.should_send_followup_subscribe(&store));

        // Delta introducing Bob resolves (10, 2) and triggers Subscribe.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    is_snapshot: false,
                    participants: alloc::vec![participant(
                        10,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 2,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.should_send_followup_subscribe(&store));
        assert_eq!(tr.wire_subs().len(), 1);
        assert_eq!(tr.wire_subs()[0].participant_id, 10);
        assert_eq!(tr.wire_subs()[0].track_id, 2);
        assert!(tr.wire_subs()[0].session_id.is_empty());
        assert_eq!(tr.wire_subs()[0].track_type, TrackType::Unspecified);
        let sent = tr.wire_subs().to_vec();
        tr.note_subscribe_sent(&sent);
        assert!(!tr.should_send_followup_subscribe(&store));

        // 1-RTT migration to epoch 2 where inbound tracks already bind (42, 7).
        let (att2, rev2) = tr.build_attach_subscribe(0);
        assert_eq!(att2.unwrap().subscriptions[0].session_id, "sess-bob");
        let inbound = InboundTracks {
            is_snapshot: true,
            tracks: alloc::vec![InboundTrack {
                receiver_id: 1,
                participant_id: 42,
                track_id: 7,
                ..Default::default()
            }],
            ..Default::default()
        };
        store.apply_attached_session("sess-b", 2, Some(&inbound));
        tr.note_attached(true, true, true, rev2);
        assert!(
            store
                .apply(snap(
                    2,
                    1,
                    alloc::vec![participant(
                        42,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 7,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                ))
                .committed
        );
        assert!(tr.remap_on_commit(&store, true, 2));
        assert!(!tr.should_send_followup_subscribe(&store));
    }

    #[test]
    fn tracker_numeric_only_never_resurrects_across_epochs_or_cold_attach() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();

        // Numeric-only cold pre-join must NOT emit Some(empty).
        tr.set_desired(
            alloc::vec![TrackSubscription {
                participant_id: 9,
                track_id: 2,
                ..Default::default()
            }],
            &store,
        );
        assert!(tr.build_attach_subscribe(0).0.is_none());

        // Same-epoch numeric-only survives same-epoch Attach, dropped on epoch change.
        assert!(store.apply(snap(1, 1, alloc::vec![])).committed);
        tr.set_desired(
            alloc::vec![TrackSubscription {
                participant_id: 9,
                track_id: 2,
                ..Default::default()
            }],
            &store,
        );
        assert!(tr.build_attach_subscribe(1).0.is_some());
        assert!(tr.build_attach_subscribe(2).0.is_none());
        assert!(store.apply(snap(2, 1, alloc::vec![])).committed);
        assert!(tr.remap_on_commit(&store, true, 2));
        assert!(tr.wire_subs().is_empty());
    }

    #[test]
    fn tracker_missing_track_stays_unresolved_when_track_list_present() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();

        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(
                        10,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }]),
                    )],
                ))
                .committed
        );
        let defer = tr.set_desired(
            alloc::vec![TrackSubscription {
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert!(defer);
        assert!(tr.wire_subs().is_empty());
        assert_eq!(
            tr.build_attach_subscribe(0).0.unwrap().subscriptions[0].track_type,
            TrackType::Video
        );
    }

    #[test]
    fn tracker_resolves_pid_plus_track_type_and_rebinds_same_epoch_track() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();

        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(
                        10,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 2,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                ))
                .committed
        );
        // participant_id + track_type (track_id == 0) resolves immediately.
        let defer = tr.set_desired(
            alloc::vec![TrackSubscription {
                participant_id: 10,
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert!(!defer);
        assert_eq!(tr.wire_subs()[0].track_id, 2);

        // Same-epoch camera restart replaces track_id 2 -> 9 -> auto-rebind.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![participant(
                        10,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 9,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert_eq!(tr.wire_subs()[0].track_id, 9);
    }

    #[test]
    fn tracker_deferred_numeric_pid_plus_track_type_resolves_on_remap() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();

        // Snapshot exists in epoch 1 without participant 10 yet.
        assert!(store.apply(snap(1, 1, alloc::vec![])).committed);
        let defer = tr.set_desired(
            alloc::vec![TrackSubscription {
                participant_id: 10,
                track_id: 0,
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert!(defer);
        assert!(tr.is_pending_remap());
        assert!(tr.wire_subs().is_empty());

        // Commit with a different participant: deferred numeric intent must not be discarded.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![participant(2, "sess-other", None)],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.wire_subs().is_empty());

        // Participant 10 appears without a video track yet -> intent must still be preserved.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 3,
                    participants: alloc::vec![participant(
                        10,
                        "sess-p10",
                        Some(alloc::vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }]),
                    )],
                    ..Default::default()
                })
                .committed
        );
        let _ = tr.remap_on_commit(&store, false, 1);
        assert!(tr.wire_subs().is_empty());

        // Video track appears in the same epoch -> deferred intent resolves to (10, 5).
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 4,
                    participants: alloc::vec![participant(
                        10,
                        "sess-p10",
                        Some(alloc::vec![Track {
                            track_id: 5,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert_eq!(tr.wire_subs().len(), 1);
        assert_eq!(tr.wire_subs()[0].participant_id, 10);
        assert_eq!(tr.wire_subs()[0].track_id, 5);
    }

    #[test]
    fn tracker_mixed_resolved_and_future_publisher_emits_immediately() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();

        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(
                        2,
                        "sess-alice",
                        Some(alloc::vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            ..Default::default()
                        }]),
                    )],
                ))
                .committed
        );

        let defer = tr.set_desired(
            alloc::vec![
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
            ],
            &store,
        );
        assert!(
            !defer,
            "valid same-epoch snapshot must not defer resolved subset"
        );
        assert!(!tr.is_pending_remap());
        assert_eq!(tr.wire_subs().len(), 1);
        assert_eq!(tr.wire_subs()[0].participant_id, 2);
        assert_eq!(tr.wire_subs()[0].track_id, 7);
        let sent = tr.wire_subs().to_vec();
        tr.note_subscribe_sent(&sent);

        // Bob joins later in the same epoch -> follow-up Subscribe carries both.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![participant(
                        10,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 3,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.should_send_followup_subscribe(&store));
        assert_eq!(tr.wire_subs().len(), 2);
        assert!(tr
            .wire_subs()
            .iter()
            .any(|s| s.participant_id == 2 && s.track_id == 7));
        assert!(tr
            .wire_subs()
            .iter()
            .any(|s| s.participant_id == 10 && s.track_id == 3));
    }

    #[test]
    fn set_desired_handles_conflict_and_cross_epoch_gap() {
        let mut store = CallStateStore::new();
        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(
                        10,
                        "sess-alice",
                        Some(alloc::vec![Track {
                            track_id: 2,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                ))
                .committed
        );
        let mut tr = SubscriptionTracker::new();
        // Force pending_sub_remap = true (cross-epoch gap) with an unresolved intent.
        tr.set_desired(
            alloc::vec![TrackSubscription {
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert!(tr.is_pending_remap());

        // Stale pid 10 (now Alice) + absent sess-bob must NOT subscribe to Alice.
        tr.set_desired(
            alloc::vec![TrackSubscription {
                participant_id: 10,
                track_id: 2,
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert!(tr.wire_subs().is_empty());

        // Same-epoch conflict where sess-bob IS present at pid 42 resolves immediately.
        assert!(
            store
                .apply(snap(
                    1,
                    2,
                    alloc::vec![
                        participant(
                            10,
                            "sess-alice",
                            Some(alloc::vec![Track {
                                track_id: 2,
                                track_type: TrackType::Video,
                                ..Default::default()
                            }]),
                        ),
                        participant(
                            42,
                            "sess-bob",
                            Some(alloc::vec![Track {
                                track_id: 9,
                                track_type: TrackType::Video,
                                ..Default::default()
                            }]),
                        ),
                    ],
                ))
                .committed
        );
        tr.set_desired(
            alloc::vec![TrackSubscription {
                participant_id: 10,
                track_id: 2,
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert_eq!(tr.wire_subs().len(), 1);
        assert_eq!(tr.wire_subs()[0].participant_id, 42);
        assert_eq!(tr.wire_subs()[0].track_id, 9);
    }

    #[test]
    fn remap_on_commit_prunes_departed_and_cleared_tracks() {
        let mut store = CallStateStore::new();
        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(
                        10,
                        "sess-bob",
                        Some(alloc::vec![Track {
                            track_id: 5,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }]),
                    )],
                ))
                .committed
        );
        let mut tr = SubscriptionTracker::new();
        tr.set_desired(
            alloc::vec![TrackSubscription {
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                ..Default::default()
            }],
            &store,
        );
        assert_eq!(tr.wire_subs().len(), 1);

        // Publisher clears tracks with an empty TrackList.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![Participant {
                        participant_id: 10,
                        tracks: Some(TrackList::default()),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.wire_subs().is_empty());

        // Republish then depart.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 3,
                    participants: alloc::vec![Participant {
                        participant_id: 10,
                        tracks: Some(TrackList {
                            tracks: alloc::vec![Track {
                                track_id: 6,
                                track_type: TrackType::Video,
                                ..Default::default()
                            }],
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert_eq!(tr.wire_subs().len(), 1);
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 4,
                    removed_participant_ids: alloc::vec![10],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.wire_subs().is_empty());
    }

    #[test]
    fn remap_clears_last_sent_wire_subs_on_unpublish_and_republish() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();
        let track_v = Track {
            track_id: 2,
            track_type: TrackType::Video,
            ..Default::default()
        };
        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(10, "s-a", Some(alloc::vec![track_v.clone()]))]
                ))
                .committed
        );
        assert!(!tr.set_desired(
            vec![TrackSubscription {
                participant_id: 10,
                track_id: 2,
                ..Default::default()
            }],
            &store
        ));
        let sent = tr.wire_subs().to_vec();
        tr.note_subscribe_sent(&sent);

        // Unpublish track 2 -> clears last_sent_wire_subs so Subscribe([]) is sent.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![participant(10, "s-a", Some(alloc::vec![]))],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.wire_subs().is_empty());
        assert!(tr.last_sent_wire_subs.is_none());
        let sent = tr.wire_subs().to_vec();
        tr.note_subscribe_sent(&sent);

        // Republish track 2 -> clears last_sent_wire_subs so Subscribe([(10, 2)]) is sent.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 3,
                    participants: alloc::vec![participant(10, "s-a", Some(alloc::vec![track_v]))],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert_eq!(tr.wire_subs().len(), 1);
        assert!(tr.should_send_followup_subscribe(&store));
    }

    #[test]
    fn track_id_collision_checks_track_type() {
        let p_audio_view = ParticipantView {
            participant_id: 10,
            session_id: "s-a".into(),
            tracks: Some(alloc::vec![Track {
                track_id: 5,
                track_type: TrackType::Audio,
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert_eq!(
            resolve_track_on_participant(&p_audio_view, 5, TrackType::Video),
            (0, TrackType::Video)
        );
        assert_eq!(
            resolve_track_on_participant(&p_audio_view, 5, TrackType::Unspecified),
            (5, TrackType::Audio)
        );
        let p_audio = participant(
            10,
            "s-a",
            Some(alloc::vec![Track {
                track_id: 5,
                track_type: TrackType::Audio,
                ..Default::default()
            }]),
        );

        let d = DesiredSub {
            session_id: "s-a".into(),
            track_type: TrackType::Video,
            origin_epoch: 0,
            sub: TrackSubscription {
                participant_id: 10,
                track_id: 5,
                ..Default::default()
            },
        };
        assert_eq!(d.unresolved().sub.track_id, 0);

        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();
        let p_video = participant(
            10,
            "s-a",
            Some(alloc::vec![Track {
                track_id: 5,
                track_type: TrackType::Video,
                ..Default::default()
            }]),
        );
        assert!(store.apply(snap(1, 1, alloc::vec![p_video])).committed);
        assert!(!tr.set_desired(
            vec![TrackSubscription {
                participant_id: 10,
                track_id: 5,
                ..Default::default()
            }],
            &store
        ));
        // Track 5 is replaced by an Audio track with the same track_id.
        assert!(
            store
                .apply(CallState {
                    epoch: 1,
                    version: 2,
                    participants: alloc::vec![p_audio],
                    ..Default::default()
                })
                .committed
        );
        assert!(tr.remap_on_commit(&store, false, 1));
        assert!(tr.wire_subs().is_empty());
    }

    #[test]
    fn empty_subscribe_during_inflight_attach_is_not_suppressed() {
        let mut store = CallStateStore::new();
        let mut tr = SubscriptionTracker::new();
        assert!(
            store
                .apply(snap(
                    1,
                    1,
                    alloc::vec![participant(
                        10,
                        "s-a",
                        Some(alloc::vec![Track {
                            track_id: 2,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }])
                    )]
                ))
                .committed
        );
        assert!(!tr.set_desired(
            vec![TrackSubscription {
                participant_id: 10,
                track_id: 2,
                ..Default::default()
            }],
            &store
        ));
        let (att, att_rev) = tr.build_attach_subscribe(0);
        assert!(att.is_some());
        tr.note_attached(false, false, true, att_rev);

        // User clears subscriptions while Attach.subscribe is still in flight (inbound_tracks empty).
        assert!(!tr.set_desired(vec![], &store));
        assert!(tr.wire_subs().is_empty());
        assert!(store.inbound_tracks_empty());
        assert!(tr.should_send_followup_subscribe(&store));
        assert!(tr.should_send_after_attach(&store, true, att_rev));

        tr.note_subscribe_sent(&[]);
        assert!(!tr.should_send_followup_subscribe(&store));
        assert!(!tr.should_send_after_attach(&store, true, att_rev));
    }
}
