//! Thin `SigClient` + `QST1` adapter over the shared `#![no_std]` [`MediaEngine`].
use super::*;
use core::ops::{Deref, DerefMut};
use media_base::engine::AudioCodec;
#[cfg(test)]
pub(super) use media_base::engine::{
    encode_rtp_into, opus_packet_samples, opus_silence, RxFrameKind, RxTrack as RxTrackState,
    SeqUnwrapper, TsUnwrapper, VarJitter, VarPacket, VarPlayout, BASE_LOSS_HINT_PCT,
    MAX_OPUS_PACKET_SAMPLES, MAX_RX_TRACKS, VAR_JITTER_MAX_BUFFERED_SAMPLES,
};
pub(super) use media_base::engine::{MediaEngine, RxMeta, RxTrack, TxConfig};
use media_base::level::TrackAudioLevel;
use media_rtp::rtp::RtpPacket;

pub(super) const RT_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(250);

pub(super) fn format_audio_levels_json(
    levels: &[TrackAudioLevel],
    pub_track_id: u32,
    client: &SigClient,
    self_participant_id: &AtomicU32,
    self_session_id: &Mutex<String>,
    participant_identities: &Mutex<ParticipantIdentityCache>,
) -> String {
    let mut sorted = levels.to_vec();
    sorted.sort_by(|a, b| {
        b.level
            .total_cmp(&a.level)
            .then_with(|| b.is_local.cmp(&a.is_local))
            .then_with(|| a.participant_id.cmp(&b.participant_id))
            .then_with(|| a.track_id.cmp(&b.track_id))
            .then_with(|| a.ssrc.cmp(&b.ssrc))
    });
    let self_pid = self_participant_id.load(Ordering::Acquire);
    let self_sid = self_session_id
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let snap = client.snapshot();
    let identities: HashMap<u32, (&str, &str)> = snap
        .participants
        .iter()
        .map(|p| {
            (
                p.participant_id,
                (p.user_id.as_str(), p.session_id.as_str()),
            )
        })
        .collect();
    let mut last_known = participant_identities
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let mut evict: Vec<u32> = Vec::new();
    let out = JsonWriter::object_string(|o| {
        o.field_str("type", "audio_levels");
        o.field_with("levels", |w| {
            w.write_array(|arr| {
                for lv in &sorted {
                    let pid = if lv.is_local {
                        self_pid
                    } else {
                        lv.participant_id
                    };
                    let live = identities.get(&pid).copied();
                    let (user_id, snap_sid) = match live {
                        Some((u, s)) => (u, s),
                        None => last_known.lookup(pid).unwrap_or(("", "")),
                    };
                    let session_id = if lv.is_local {
                        self_sid.as_str()
                    } else {
                        snap_sid
                    };
                    let track_id = if lv.is_local {
                        pub_track_id
                    } else {
                        lv.track_id
                    };
                    arr.push_object(|item| {
                        item.field_u32("participant_id", pid);
                        item.field_str("user_id", user_id);
                        item.field_str("session_id", session_id);
                        item.field_u32("track_id", track_id);
                        item.field_u32("ssrc", lv.ssrc);
                        item.field_f32("level", lv.level);
                        item.field_u8("dbov", lv.dbov);
                        item.field_bool("is_speaking", lv.is_speaking);
                        item.field_bool("is_local", lv.is_local);
                        item.field_bool("from_extension", lv.from_extension);
                    });
                    if !lv.is_local && live.is_none() && lv.level == 0.0 && !lv.is_speaking {
                        evict.push(pid);
                    }
                }
            });
        });
    });
    for pid in evict {
        last_known.evict_departed(pid);
    }
    drop(last_known);
    out
}

#[cfg(test)]
pub(super) fn encode_rtp(
    pt: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut out = vec![0u8; 12 + payload.len()];
    let n = encode_rtp_into(pt, marker, seq, ts, ssrc, payload, &mut out).expect("rtp buf fits");
    out.truncate(n);
    out
}

pub(super) fn decode_rtp_span(pkt: &[u8]) -> Option<(u8, u16, u32, u32, usize, usize)> {
    let parsed = RtpPacket::parse_raw(pkt).ok()?;
    Some((
        parsed.payload_type,
        parsed.sequence,
        parsed.timestamp,
        parsed.ssrc,
        parsed.payload_offset,
        parsed.payload.len(),
    ))
}

#[cfg(test)]
pub(super) fn decode_rtp(pkt: &[u8]) -> Option<(u8, u16, u32, u32, &[u8])> {
    let (pt, seq, ts, ssrc, off, len) = decode_rtp_span(pkt)?;
    Some((pt, seq, ts, ssrc, &pkt[off..off + len]))
}

pub(super) struct AudioPubSpec {
    pub(super) track_id: u32,
    pub(super) ssrc: u32,
    pub(super) rtx_ssrc: u32,
    pub(super) payload_type: u8,
    pub(super) rtx_payload_type: u8,
    pub(super) red_payload_type: u8,
    pub(super) muted: bool,
    pub(super) dtx: bool,
}

pub(super) fn alloc_distinct_rtx_ssrc(primary_ssrc: u32) -> u32 {
    loop {
        let cand = random_u32().max(1);
        if cand != primary_ssrc {
            return cand;
        }
    }
}

pub(super) fn extract_audio_pub(tracks: &[Track]) -> Option<AudioPubSpec> {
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

pub(super) fn varint_len(v: u64) -> usize {
    match v {
        0..=63 => 1,
        64..=16_383 => 2,
        16_384..=1_073_741_823 => 4,
        _ => 8,
    }
}

pub(super) fn estimate_qst1_bytes(
    seq: u64,
    tracks: &[TrackRxStats],
    health: AudioHealthStats,
) -> usize {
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

pub(super) fn update_muted_set(
    set: &Mutex<HashSet<String>>,
    has_any: &AtomicBool,
    session_id: &str,
    muted: bool,
) -> bool {
    let mut set = set.lock().unwrap_or_else(|e| e.into_inner());
    if muted {
        if !set.contains(session_id) && set.len() >= media_signal::state::MAX_TRACKED_PARTICIPANTS {
            return false;
        }
        set.insert(session_id.to_owned());
    } else {
        set.remove(session_id);
    }
    has_any.store(!set.is_empty(), Ordering::Release);
    true
}

pub(super) struct AudioPipeline {
    pub(super) engine: MediaEngine<OpusCodec>,
    pub(super) pub_track_id: u32,
    #[cfg(test)]
    pub(super) active_pub_ssrc: Arc<AtomicU32>,
    pub(super) mix_out: Vec<f32>,
    pub(super) software_aec: Option<media_aec::EchoCanceller>,
    pub(super) capture_scratch: [f32; FRAME_SAMPLES],
    pub(super) transport_is_quic: Arc<AtomicBool>,
    pub(super) muted_participants: Arc<Mutex<HashSet<String>>>,
    pub(super) has_muted_participants: Arc<AtomicBool>,
    pub(super) media_blocked: Arc<AtomicBool>,
    pub(super) inbound_auth_gen: Arc<AtomicU64>,
    pub(super) generation: u32,
    pub(super) draining_gen: u32,
    pub(super) has_seen_inbound: bool,
    pub(super) capture_drops: u32,
    pub(super) capture_dropped_samples: Arc<AtomicU64>,
    pub(super) unrouted_drops: u64,
    pub(super) age_drops: u64,
    pub(super) stats_send_failures: u32,
    pub(super) stats_seq: u64,
    pub(super) last_stats_ms: u64,
}

impl Deref for AudioPipeline {
    type Target = MediaEngine<OpusCodec>;
    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}

impl DerefMut for AudioPipeline {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.engine
    }
}

impl AudioPipeline {
    pub(super) fn new(
        codec: OpusCodec,
        local_ssrc: u32,
        publish_audio: bool,
        media_blocked: Arc<AtomicBool>,
        capture_dropped_samples: Arc<AtomicU64>,
    ) -> Self {
        let tx = TxConfig {
            ssrc: local_ssrc,
            payload_type: OPUS_PT,
            rtx_ssrc: alloc_distinct_rtx_ssrc(local_ssrc),
            rtx_pt: RTX_PAYLOAD_TYPE,
            red_pt: RED_PAYLOAD_TYPE,
            red: true,
            rtx: true,
            publish: publish_audio,
            dtx: true,
            bitrate_bps: DEFAULT_BITRATE as u32,
            initial_seq: random_u16(),
            initial_ts: random_u32(),
            initial_rtx_seq: random_u16(),
            preserve_clock: false,
        };
        Self {
            engine: MediaEngine::new(codec, tx),
            pub_track_id: 1,
            #[cfg(test)]
            active_pub_ssrc: Arc::new(AtomicU32::new(local_ssrc)),
            mix_out: vec![0.0f32; FRAME_SAMPLES],
            software_aec: None,
            capture_scratch: [0.0f32; FRAME_SAMPLES],
            transport_is_quic: Arc::new(AtomicBool::new(false)),
            muted_participants: Arc::new(Mutex::new(HashSet::new())),
            has_muted_participants: Arc::new(AtomicBool::new(false)),
            media_blocked,
            inbound_auth_gen: Arc::new(AtomicU64::new(0)),
            generation: 0,
            draining_gen: 0,
            has_seen_inbound: false,
            capture_drops: 0,
            capture_dropped_samples,
            unrouted_drops: 0,
            age_drops: 0,
            stats_send_failures: 0,
            stats_seq: 0,
            last_stats_ms: 0,
        }
    }

    pub(super) fn configure_red_rtx(
        &mut self,
        rtx_ssrc: u32,
        red: bool,
        rtx: bool,
        transport_is_quic: Arc<AtomicBool>,
    ) {
        self.engine.red = red;
        self.engine.rtx = rtx;
        self.engine.red_pt = if red { RED_PAYLOAD_TYPE } else { 0 };
        self.engine.rtx_pt = if rtx { RTX_PAYLOAD_TYPE } else { 0 };
        self.engine.rtx_ssrc = if rtx && rtx_ssrc != 0 && rtx_ssrc != self.engine.packetizer.ssrc {
            rtx_ssrc
        } else {
            0
        };
        self.transport_is_quic = transport_is_quic;
    }

    pub(super) fn is_quic_transport(&self) -> bool {
        self.transport_is_quic.load(Ordering::Acquire)
    }

    pub(super) fn set_inbound_auth_gen(&mut self, inbound_auth_gen: Arc<AtomicU64>) {
        self.inbound_auth_gen = inbound_auth_gen;
    }

    pub(super) fn set_software_aec(&mut self, enabled: bool, delay_ms: i32) {
        if enabled {
            let aec = self
                .software_aec
                .get_or_insert_with(media_aec::EchoCanceller::new);
            aec.set_stream_delay_ms(delay_ms);
        } else {
            self.software_aec = None;
        }
    }

    pub(super) fn set_muted_participants_store(
        &mut self,
        muted_participants: Arc<Mutex<HashSet<String>>>,
        has_muted_participants: Arc<AtomicBool>,
    ) {
        self.muted_participants = muted_participants;
        self.has_muted_participants = has_muted_participants;
    }

    pub(super) fn is_session_muted(&self, session_id: &str) -> bool {
        !session_id.is_empty()
            && self.has_muted_participants.load(Ordering::Acquire)
            && self
                .muted_participants
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(session_id)
    }

    pub(super) fn evict_muted_session(&mut self, session_id: &str) {
        self.engine.drop_session(session_id);
    }

    #[cfg(test)]
    pub(super) fn set_participant_muted(&mut self, session_id: &str, muted: bool) {
        if session_id.is_empty() {
            return;
        }
        let updated = update_muted_set(
            &self.muted_participants,
            &self.has_muted_participants,
            session_id,
            muted,
        );
        if muted && updated {
            self.engine.drop_session(session_id);
        }
    }

    pub(super) fn sync_authoritative_inbound(&mut self) {
        if !self.has_seen_inbound
            && self.inbound_auth_gen.load(Ordering::Acquire) == self.generation as u64 + 1
        {
            self.has_seen_inbound = true;
        }
    }

    pub(super) fn apply_publication(&mut self, tracks: &[Track]) {
        match extract_audio_pub(tracks) {
            None => {
                self.engine.publish_audio = false;
                self.engine.track_muted = false;
                self.engine.reset_tx_state();
            }
            Some(spec) => {
                let ssrc_changed = self.engine.packetizer.ssrc != spec.ssrc;
                let tx = TxConfig {
                    ssrc: spec.ssrc,
                    payload_type: spec.payload_type,
                    rtx_ssrc: spec.rtx_ssrc,
                    rtx_pt: spec.rtx_payload_type,
                    red_pt: spec.red_payload_type,
                    red: spec.red_payload_type != 0,
                    rtx: spec.rtx_payload_type != 0
                        && spec.rtx_ssrc != 0
                        && spec.rtx_ssrc != spec.ssrc,
                    publish: true,
                    dtx: spec.dtx,
                    bitrate_bps: 0,
                    initial_seq: random_u16(),
                    initial_ts: random_u32(),
                    initial_rtx_seq: random_u16(),
                    preserve_clock: !ssrc_changed,
                };
                self.engine.track_muted = spec.muted;
                self.engine.configure_tx(tx);
                if ssrc_changed {
                    self.pub_track_id = spec.track_id;
                    #[cfg(test)]
                    self.active_pub_ssrc.store(spec.ssrc, Ordering::Release);
                } else if self.pub_track_id != spec.track_id {
                    self.pub_track_id = spec.track_id;
                    self.engine.packetizer.source_epoch = self.engine.alloc_source_epoch();
                }
            }
        }
    }

    pub(super) fn on_generation_changed(&mut self, generation: u32) {
        if generation > self.generation {
            self.generation = generation;
            self.draining_gen = 0;
            self.close_decoders();
            self.engine.on_path_changed();
            self.has_seen_inbound = false;
        }
    }

    pub(super) fn on_hitless_handover(&mut self, prev_gen: u32, new_gen: u32) {
        if new_gen > self.generation {
            self.generation = new_gen;
            self.draining_gen = if prev_gen > 0 && prev_gen < new_gen {
                prev_gen
            } else {
                0
            };
            self.engine.on_path_changed();
        }
    }

    pub(super) fn reconcile_inbound(&mut self, client: &SigClient, now_ms: u64) {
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
            let stale: Vec<u32> = self
                .engine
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
                self.engine.evict_key(ssrc);
            }
            return;
        }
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
        for (&ssrc, tr) in &self.engine.rx_tracks {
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
                    let rebound = (!tr.session_key.is_empty())
                        .then(|| {
                            active.iter().find_map(|(&new_ssrc, &(rid, pid, tid))| {
                                (tid == tr.track_id && session_of(pid) == tr.session_key)
                                    .then_some((new_ssrc, rid, pid))
                            })
                        })
                        .flatten();
                    if let Some((new_ssrc, rid, pid)) = rebound {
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
            self.engine.evict_key(ssrc);
        }
        for (ssrc, rid, pid, new_ssrc) in to_rebind {
            if let Some(alias) = new_ssrc {
                self.engine.bind_alias(alias, ssrc);
            }
            if let Some(tr) = self.engine.rx_tracks.get_mut(&ssrc) {
                tr.receiver_id = rid;
                tr.participant_id = pid;
                if let Some(new_ssrc) = new_ssrc {
                    tr.primary_ssrc = new_ssrc;
                }
            }
        }
        for (ssrc, rid, pid, tid) in to_reset {
            self.engine.evict_key(ssrc);
            self.engine.codec.open_decoder(ssrc);
            let src_epoch = self.engine.alloc_source_epoch();
            let mut st = RxTrack::new(rid, pid, tid, src_epoch, now_ms);
            st.set_playout_delay(self.engine.playout_delay());
            st.primary_ssrc = ssrc;
            st.session_key = session_of(pid).to_owned();
            st.session_key_pid = pid;
            st.session_key_gen = self.generation;
            self.engine.rx_tracks.insert(ssrc, st);
        }
    }

    pub(super) fn capture_frame(&mut self, pcm: &[f32], client: &SigClient, now_ms: u64) {
        if !self.engine.publish_audio
            || self.media_blocked.load(Ordering::Acquire)
            || !client.can_send_rtp()
        {
            return;
        }
        let is_quic = self.is_quic_transport();
        let max_dg = client.max_datagram_size();
        if pcm.len() == FRAME_SAMPLES {
            if let Some(aec) = self.software_aec.as_mut() {
                self.capture_scratch.copy_from_slice(pcm);
                aec.process_capture_20ms(&mut self.capture_scratch);
                self.engine
                    .encode_frame(&self.capture_scratch, is_quic, max_dg, now_ms, |pkt| {
                        client.send_rtp(pkt)
                    });
                return;
            }
        }
        self.engine
            .encode_frame(pcm, is_quic, max_dg, now_ms, |pkt| client.send_rtp(pkt));
    }

    pub(super) fn ingest_rtcp(
        &mut self,
        generation: u32,
        pkt: &[u8],
        client: &SigClient,
        now_ms: u64,
    ) {
        if self.media_blocked.load(Ordering::Acquire)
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
        let is_quic = self.is_quic_transport();
        let rtt_ms = client
            .rtt()
            .filter(|r| !r.is_zero())
            .map(|r| r.as_millis() as u32);
        self.engine
            .ingest_rtcp(pkt, is_quic, rtt_ms, now_ms, |rtp| client.send_rtp(rtp));
    }

    fn accept_route(route: ResolvedMediaRoute) -> bool {
        route.codec == CodecId::Opus
            && matches!(
                route.track_type,
                TrackType::Audio | TrackType::ScreenShareAudio | TrackType::Unspecified
            )
    }

    fn lookup_rtx_fallback_ssrc(
        rtx_ssrc: u32,
        route: ResolvedMediaRoute,
        client: &SigClient,
    ) -> Option<u32> {
        for t in client.inbound_tracks() {
            if t.rtx_ssrc == rtx_ssrc && t.ssrc != 0 && t.ssrc != rtx_ssrc {
                return Some(t.ssrc);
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
                            return Some(layer.ssrc);
                        }
                    }
                }
            }
        }
        None
    }

    pub(super) fn ingest_rtp(
        &mut self,
        pkt: InboundRtp,
        client: &SigClient,
        t0: Instant,
        now_ms: u64,
    ) {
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
                && self.engine.rx_tracks.values().any(|tr| {
                    tr.receiver_id == route.receiver_id
                        && !tr.session_key.is_empty()
                        && tr.session_key_pid == route.participant_id
                        && tr.session_key_gen == pkt.generation
                })
        } else {
            let key = self
                .engine
                .ssrc_alias
                .get(&pkt.ssrc)
                .copied()
                .unwrap_or(pkt.ssrc);
            self.engine.rx_tracks.get(&key).is_some_and(|tr| {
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
                    self.engine
                        .rx_tracks
                        .values()
                        .find(|tr| {
                            tr.receiver_id == route.receiver_id
                                && !tr.session_key.is_empty()
                                && tr.session_key_pid == route.participant_id
                                && tr.session_key_gen == pkt.generation
                        })
                        .map(|tr| tr.session_key.clone())
                } else {
                    let key = self
                        .engine
                        .ssrc_alias
                        .get(&pkt.ssrc)
                        .copied()
                        .unwrap_or(pkt.ssrc);
                    self.engine
                        .rx_tracks
                        .get(&key)
                        .map(|tr| tr.session_key.clone())
                }
            } else {
                None
            };
            if let Some(sid) = muted_sid {
                if self.is_session_muted(&sid) {
                    self.engine.drop_session(&sid);
                    return;
                }
            }
        }
        if route.receiver_id != 0 {
            self.has_seen_inbound = true;
        }
        let fallback_ssrc = if route.is_rtx {
            Self::lookup_rtx_fallback_ssrc(pkt.ssrc, route, client)
        } else {
            None
        };
        let is_quic = self.is_quic_transport();
        let rtt_ms = client
            .rtt()
            .filter(|r| !r.is_zero())
            .map(|r| r.as_millis() as u32);
        let meta = RxMeta {
            receiver_id: route.receiver_id,
            participant_id: route.participant_id,
            track_id: route.track_id,
            generation: pkt.generation,
            is_rtx: route.is_rtx,
            is_red: route.is_red,
            session_key: &pub_session_id,
        };
        self.engine.ingest_rtp(
            pkt.raw(),
            meta,
            self.generation,
            is_quic,
            rtt_ms,
            arrival_ms,
            now_ms,
            fallback_ssrc,
            |rtcp| client.send_rtcp(rtcp),
        );
    }

    pub(super) fn render_frame(&mut self, now_ms: u64) -> &[f32] {
        let has_muted = self.has_muted_participants.load(Ordering::Acquire);
        let muted_set = &self.muted_participants;
        let out: &mut [f32; FRAME_SAMPLES] = (&mut self.mix_out[..FRAME_SAMPLES])
            .try_into()
            .expect("mix_out is FRAME_SAMPLES");
        self.engine.render_frame(now_ms, out, |sid| {
            has_muted
                && muted_set
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(sid)
        });
        if let Some(aec) = self.software_aec.as_mut() {
            aec.analyze_render_20ms(&self.mix_out);
        }
        &self.mix_out
    }

    pub(super) fn stats_snapshot(&mut self, seq: u64) -> (Vec<TrackRxStats>, AudioHealthStats) {
        let ring_drops = self
            .capture_dropped_samples
            .load(Ordering::Relaxed)
            .div_ceil(FRAME_SAMPLES as u64)
            .min(u32::MAX as u64) as u32;
        let mut raw_tracks = Vec::with_capacity(self.engine.rx_tracks.len());
        let h = self.engine.stats_snapshot(
            self.capture_drops.saturating_add(ring_drops),
            &mut raw_tracks,
        );
        let mut tracks: Vec<TrackRxStats> = raw_tracks
            .into_iter()
            .take(MAX_STATS_TRACKS)
            .map(|t| TrackRxStats {
                track_id: t.track_id,
                source_epoch: t.source_epoch,
                played_ms: t.played_ms,
                concealed_ms: t.concealed_ms,
                underruns: t.underruns,
                buffer_ms: t.buffer_ms,
                packets_lost: t.packets_lost,
                packets_recovered: t.packets_recovered,
            })
            .collect();
        let health = AudioHealthStats {
            max_glitch_ms: h.max_glitch_ms,
            uplink_drops: h.uplink_drops,
        };
        while !tracks.is_empty() && estimate_qst1_bytes(seq, &tracks, health) > MAX_STATS_FRAME {
            tracks.pop();
        }
        (tracks, health)
    }

    pub(super) fn maybe_emit_audio_levels(
        &mut self,
        now_ms: u64,
        events: &EventQueue,
        scratch: &mut Vec<TrackAudioLevel>,
    ) {
        if self.engine.poll_audio_levels(now_ms, scratch) == 0 {
            return;
        }
        events.push_audio_levels(scratch, self.pub_track_id);
    }

    pub(super) fn maybe_send_stats(&mut self, now_ms: u64, client: &SigClient) {
        if self.media_blocked.load(Ordering::Acquire)
            || !client.media_capable()
            || !matches!(
                client.state(),
                ClientState::Attached | ClientState::Handover
            )
        {
            return;
        }
        let rtt_ms = client
            .rtt()
            .filter(|r| !r.is_zero())
            .map(|r| r.as_millis() as u32);
        self.engine
            .tick_rtcp(now_ms, rtt_ms, |rtcp| client.send_rtcp(rtcp));
        if now_ms.saturating_sub(self.last_stats_ms) < STATS_INTERVAL_MS {
            return;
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

    pub(super) fn final_stats(&mut self) -> Option<(u64, Vec<TrackRxStats>, AudioHealthStats)> {
        let next_seq = self.stats_seq.wrapping_add(1).max(1);
        let (tracks, health) = self.stats_snapshot(next_seq);
        if tracks.is_empty() && health.uplink_drops == 0 {
            return None;
        }
        self.stats_seq = next_seq;
        Some((self.stats_seq, tracks, health))
    }

    pub(super) fn close_decoders(&mut self) {
        self.engine.clear_receivers();
    }

    #[cfg(test)]
    pub(super) fn push_rx_frame(
        tr: &mut RxTrack,
        seq: u16,
        ts: u32,
        payload: &[u8],
        packet_samples: usize,
        arrival_ms: u64,
        kind: RxFrameKind,
    ) -> (bool, u64) {
        tr.push_frame(seq, ts, payload, packet_samples, arrival_ms, kind)
    }

    #[cfg(test)]
    pub(super) fn maybe_emit_nack(
        rtcp_buf: &mut Vec<u8>,
        local_ssrc: u32,
        tr: &mut RxTrack,
        fallback_ssrc: u32,
        ref_pkt: (u16, u64),
        now_ms: u64,
        client: &SigClient,
    ) {
        let rtt_ms = client
            .rtt()
            .filter(|r| !r.is_zero())
            .map(|r| r.as_millis() as u32);
        MediaEngine::<OpusCodec>::emit_nack_for(
            rtcp_buf,
            local_ssrc,
            tr,
            fallback_ssrc,
            ref_pkt,
            rtt_ms,
            now_ms,
            &mut |rtcp| client.send_rtcp(rtcp),
        );
    }
}
