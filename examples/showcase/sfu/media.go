package main

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"math"
	"slices"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/pion/rtcp"
	"github.com/thesyncim/gopus"
)

type nackKey struct {
	ssrc uint32
	seq  uint16
}

type dedupEntry struct {
	window   quicmedia.RTPSeqDedup
	lastSeen uint64
}

type sessionMediaSink struct {
	hub    *Hub
	sess   *Session
	connID uint64
}

// Only a single audio track without a signaled primary can accept an unknown SSRC.
// Returns (track, isRTX, isUnboundFallback).
func matchTrack(tracks []*piccolopb.Track, inferred map[uint32]uint32, src uint32) (*piccolopb.Track, bool, bool) {
	if src == 0 {
		return nil, false, false
	}
	for _, tr := range tracks {
		if tr == nil {
			continue
		}
		for _, l := range tr.Layers {
			if l != nil && l.Ssrc == src {
				return tr, false, false
			}
		}
		if inferred[tr.TrackId] == src {
			return tr, false, false
		}
	}
	for _, tr := range tracks {
		if tr == nil {
			continue
		}
		for _, l := range tr.Layers {
			if l != nil && l.RtxSsrc == src {
				return tr, true, false
			}
		}
	}
	var fallback *piccolopb.Track
	unbound := 0
	for _, tr := range tracks {
		if tr == nil || !isAudioTrack(tr) {
			continue
		}
		bound := inferred[tr.TrackId] != 0
		for _, l := range tr.Layers {
			if l != nil && l.Ssrc != 0 {
				bound = true
				break
			}
		}
		if !bound {
			fallback = tr
			unbound++
		}
	}
	if unbound != 1 {
		return nil, false, false
	}
	return fallback, false, true
}

func matchExactPrimaryTrack(tracks []*piccolopb.Track, inferred map[uint32]uint32, src uint32) *piccolopb.Track {
	if src == 0 {
		return nil
	}
	for _, tr := range tracks {
		if tr == nil {
			continue
		}
		for _, l := range tr.Layers {
			if l != nil && l.Ssrc == src {
				return tr
			}
		}
		if inferred[tr.TrackId] == src {
			return tr
		}
	}
	return nil
}

func (s *sessionMediaSink) OnRTP(pkt []byte) {
	if len(pkt) > quicmedia.MaxRTPDatagram {
		return
	}
	payload, ok := quicmedia.RTPPayload(pkt)
	if !ok {
		return
	}
	srcSSRC, pt := binary.BigEndian.Uint32(pkt[8:12]), pkt[1]&0x7f
	type fwd struct {
		mc      *quicmedia.Conn
		peer    *Session
		dstSSRC uint32
	}
	h := s.hub
	h.mu.Lock()
	active := !s.sess.closed && !s.sess.muted && s.sess.conn != nil && s.sess.conn.id == s.connID
	draining := !s.sess.closed && !s.sess.muted && s.sess.drainingConn != nil && s.sess.drainingConn.id == s.connID
	if !active && !draining {
		zero := s.sess.closed || s.sess.muted
		h.mu.Unlock()
		if zero {
			s.sess.audioLevel.Store(0)
		}
		return
	}
	tr, isRTX, isUnbound := matchTrack(s.sess.tracks, s.sess.inferredIngressSSRC, srcSSRC)
	if tr == nil || tr.Muted || tr.Paused {
		h.mu.Unlock()
		return
	}
	if isUnbound && !isRTX && isAudioTrack(tr) {
		isRTXPT := pt == quicmedia.RTXPayloadType
		for _, enc := range tr.Encodings {
			if enc != nil && enc.RtxPayloadType != 0 && enc.RtxPayloadType == uint32(pt) {
				isRTXPT = true
				break
			}
		}
		if isRTXPT {
			h.mu.Unlock()
			return
		}
		if s.sess.inferredIngressSSRC == nil {
			s.sess.inferredIngressSSRC = make(map[uint32]uint32)
		}
		s.sess.inferredIngressSSRC[tr.TrackId] = srcSSRC
	}
	trackID := tr.TrackId
	if s.sess.dedup == nil {
		s.sess.dedup = make(map[uint32]dedupEntry)
	}
	entry, known := s.sess.dedup[srcSSRC]
	if !entry.window.Allow(binary.BigEndian.Uint16(pkt[2:4])) {
		h.mu.Unlock()
		h.uplinkDupsDeduped.Add(1)
		return
	}
	const maxDedupSources = 64
	if !known && len(s.sess.dedup) >= maxDedupSources {
		var oldestKey uint32
		var oldestSeen uint64
		hasOldest := false
		for key, candidate := range s.sess.dedup {
			if !hasOldest || candidate.lastSeen < oldestSeen {
				oldestKey = key
				oldestSeen = candidate.lastSeen
				hasOldest = true
			}
		}
		if hasOldest {
			delete(s.sess.dedup, oldestKey)
		}
	}
	s.sess.dedupSeq++
	entry.lastSeen = s.sess.dedupSeq
	s.sess.dedup[srcSSRC] = entry
	if !isRTX && isAudioTrack(tr) {
		isRED := pt == quicmedia.REDPayloadType
		isOpus := pt == quicmedia.DefaultPayloadType || pt == 111
		for _, enc := range tr.Encodings {
			if enc != nil && enc.Codec == piccolopb.CodecId_CODEC_ID_OPUS {
				isOpus = isOpus || (enc.PayloadType != 0 && enc.PayloadType == uint32(pt))
				isRED = isRED || (enc.RedPayloadType != 0 && enc.RedPayloadType == uint32(pt))
			}
		}
		if isRED {
			payload = quicmedia.REDPrimaryPayload(payload)
		}
		if (isOpus || isRED) && len(payload) > 0 {
			s.sess.queueMeterLocked(h, payload)
		}
	}
	pubPID := s.sess.participantID
	var targetArr [2 * maxParticipants]fwd
	targets := targetArr[:0]
	for _, peer := range h.sessions {
		if peer.closed || peer.sessionID == s.sess.sessionID {
			continue
		}
		for _, it := range peer.inbound {
			if it.ParticipantId == pubPID && it.TrackId == trackID && !it.Paused {
				dstSSRC := it.Ssrc
				if isRTX {
					if it.RtxSsrc == 0 {
						break
					}
					dstSSRC = it.RtxSsrc
				}
				if peer.conn != nil && peer.conn.mc != nil {
					targets = append(targets, fwd{peer.conn.mc, peer, dstSSRC})
				}
				if peer.drainingConn != nil && peer.drainingConn != peer.conn && peer.drainingConn.mc != nil {
					targets = append(targets, fwd{peer.drainingConn.mc, peer, dstSSRC})
				}
				break
			}
		}
	}
	h.mu.Unlock()
	s.sess.txPackets.Add(1)
	s.sess.txBytes.Add(uint64(len(pkt)))
	var scratch [quicmedia.MaxRTPDatagram]byte
	for _, t := range targets {
		sent := false
		if t.dstSSRC != 0 && t.dstSSRC != srcSSRC {
			copy(scratch[:len(pkt)], pkt)
			binary.BigEndian.PutUint32(scratch[8:12], t.dstSSRC)
			sent = t.mc.SendRTP(scratch[:len(pkt)])
		} else {
			sent = t.mc.SendRTP(pkt)
		}
		if sent {
			t.peer.rxPackets.Add(1)
			t.peer.rxBytes.Add(uint64(len(pkt)))
		}
	}
	if !isRTX {
		s.sess.updateUplinkJitter(binary.BigEndian.Uint32(pkt[4:8]), time.Now().UnixNano())
	}
}

func (s *Session) updateUplinkJitter(rtpTS uint32, arrivalUnixNano int64) {
	transit := float64(arrivalUnixNano)/1e6 - float64(rtpTS)/48.0
	s.jitterMu.Lock()
	if !s.hasLastRTP {
		s.hasLastRTP = true
		s.lastRTPTransit = transit
		s.jitterMu.Unlock()
		return
	}
	d := math.Abs(transit - s.lastRTPTransit)
	if d > 5000 {
		s.lastRTPTransit = transit
		s.jitterMu.Unlock()
		return
	}
	s.lastRTPTransit = transit
	s.uplinkJitter += (d - s.uplinkJitter) / 16.0
	s.jitterMu.Unlock()
}

func (s *Session) currentUplinkJitterMs() float64 {
	s.jitterMu.Lock()
	j := s.uplinkJitter
	s.jitterMu.Unlock()
	return math.Round(j*10) / 10
}

func (s *sessionMediaSink) OnRTCP(pkts []rtcp.Packet) {
	if len(pkts) == 0 {
		return
	}
	type nackFwd struct {
		mc   *quicmedia.Conn
		nack rtcp.TransportLayerNack
	}
	type rrFwd struct {
		mc         *quicmedia.Conn
		senderSSRC uint32
		block      rtcp.ReceptionReport
	}
	type srFwd struct {
		mc *quicmedia.Conn
		sr rtcp.SenderReport
	}
	var fwds []nackFwd
	var rrFwds []rrFwd
	var srFwds []srFwd
	h := s.hub
	h.mu.Lock()
	active := !s.sess.closed && s.sess.conn != nil && s.sess.conn.id == s.connID
	draining := !s.sess.closed && s.sess.drainingConn != nil && s.sess.drainingConn.id == s.connID
	if !active && !draining {
		h.mu.Unlock()
		return
	}
	resolvePublisher := func(mediaSSRC uint32) (*Session, uint32) {
		if mediaSSRC == 0 {
			return nil, 0
		}
		// 1. Check subscriber inbound mapping (it.Ssrc -> publisher primary l.Ssrc).
		for _, it := range s.sess.inbound {
			if it == nil || it.Ssrc != mediaSSRC {
				continue
			}
			for _, peer := range h.sessions {
				if peer.closed || peer.sessionID == s.sess.sessionID || peer.participantID != it.ParticipantId {
					continue
				}
				for _, tr := range peer.tracks {
					if tr == nil || tr.TrackId != it.TrackId {
						continue
					}
					for _, l := range tr.Layers {
						if l != nil && l.Ssrc != 0 {
							return peer, l.Ssrc
						}
					}
					if ssrc := peer.inferredIngressSSRC[tr.TrackId]; ssrc != 0 {
						return peer, ssrc
					}
				}
			}
		}
		// 2. Fallback: direct publisher primary l.Ssrc match.
		for _, peer := range h.sessions {
			if peer.closed || peer.sessionID == s.sess.sessionID {
				continue
			}
			for _, tr := range peer.tracks {
				if tr == nil {
					continue
				}
				for _, l := range tr.Layers {
					if l != nil && l.Ssrc == mediaSSRC {
						return peer, l.Ssrc
					}
				}
				if ssrc := peer.inferredIngressSSRC[tr.TrackId]; ssrc == mediaSSRC {
					return peer, ssrc
				}
			}
		}
		return nil, 0
	}
	forwardReports := func(sender uint32, reports []rtcp.ReceptionReport) {
		for _, rb := range reports {
			pub, pubSSRC := resolvePublisher(rb.SSRC)
			if pub != nil && pub.conn != nil && pub.conn.mc != nil && pubSSRC != 0 {
				rb.SSRC = pubSSRC
				rrFwds = append(rrFwds, rrFwd{mc: pub.conn.mc, senderSSRC: sender, block: rb})
			}
		}
	}
	now := time.Now()
	const maxSubNacks = 64
	const nackCoalesceWindow = 40 * time.Millisecond
	for _, p := range pkts {
		switch msg := p.(type) {
		case *rtcp.TransportLayerNack:
			if msg == nil || msg.MediaSSRC == 0 {
				continue
			}
			pub, pubSSRC := resolvePublisher(msg.MediaSSRC)
			if pub != nil && pub.conn != nil && pub.conn.mc != nil && pubSSRC != 0 {
				var seqs []uint16
				if s.sess.nackCoalesce == nil {
					s.sess.nackCoalesce = make(map[nackKey]time.Time)
				} else if len(s.sess.nackCoalesce) >= maxSubNacks {
					for k, ts := range s.sess.nackCoalesce {
						if now.Sub(ts) >= nackCoalesceWindow {
							delete(s.sess.nackCoalesce, k)
						}
					}
				}
				for _, pair := range msg.Nacks {
					if len(s.sess.nackCoalesce) >= maxSubNacks {
						break
					}
					pair.Range(func(seq uint16) bool {
						k := nackKey{ssrc: pubSSRC, seq: seq}
						if last, ok := s.sess.nackCoalesce[k]; !ok || now.Sub(last) >= nackCoalesceWindow {
							if !ok && len(s.sess.nackCoalesce) >= maxSubNacks {
								return false
							}
							s.sess.nackCoalesce[k] = now
							seqs = append(seqs, seq)
						}
						return true
					})
				}
				if len(seqs) > 0 {
					fwd := rtcp.TransportLayerNack{
						SenderSSRC: msg.SenderSSRC,
						MediaSSRC:  pubSSRC,
						Nacks:      rtcp.NackPairsFromSequenceNumbers(seqs),
					}
					fwds = append(fwds, nackFwd{mc: pub.conn.mc, nack: fwd})
				}
			}
		case *rtcp.ReceiverReport:
			if msg == nil {
				continue
			}
			forwardReports(msg.SSRC, msg.Reports)
		case *rtcp.SenderReport:
			if msg == nil {
				continue
			}
			forwardReports(msg.SSRC, msg.Reports)
			tr := matchExactPrimaryTrack(s.sess.tracks, s.sess.inferredIngressSSRC, msg.SSRC)
			if tr != nil {
				trackID := tr.TrackId
				pubPID := s.sess.participantID
				for _, peer := range h.sessions {
					if peer.closed || peer.sessionID == s.sess.sessionID {
						continue
					}
					for _, it := range peer.inbound {
						if it != nil && it.ParticipantId == pubPID && it.TrackId == trackID && !it.Paused && it.Ssrc != 0 {
							sr := rtcp.SenderReport{
								SSRC:        it.Ssrc,
								NTPTime:     msg.NTPTime,
								RTPTime:     msg.RTPTime,
								PacketCount: msg.PacketCount,
								OctetCount:  msg.OctetCount,
							}
							if peer.conn != nil && peer.conn.mc != nil {
								srFwds = append(srFwds, srFwd{mc: peer.conn.mc, sr: sr})
							}
							if peer.drainingConn != nil && peer.drainingConn != peer.conn && peer.drainingConn.mc != nil {
								srFwds = append(srFwds, srFwd{mc: peer.drainingConn.mc, sr: sr})
							}
							break
						}
					}
				}
			}
		}
	}
	h.mu.Unlock()

	for i := range fwds {
		raw, err := rtcp.Marshal([]rtcp.Packet{
			&rtcp.ReceiverReport{SSRC: fwds[i].nack.SenderSSRC},
			&fwds[i].nack,
		})
		if err == nil && len(raw) <= quicmedia.MaxRTPDatagram {
			fwds[i].mc.SendRTCP(raw)
		}
	}
	for i := range rrFwds {
		raw, err := rtcp.Marshal([]rtcp.Packet{
			&rtcp.ReceiverReport{
				SSRC:    rrFwds[i].senderSSRC,
				Reports: []rtcp.ReceptionReport{rrFwds[i].block},
			},
		})
		if err == nil && len(raw) <= quicmedia.MaxRTPDatagram {
			rrFwds[i].mc.SendRTCP(raw)
		}
	}
	for i := range srFwds {
		raw, err := rtcp.Marshal([]rtcp.Packet{&srFwds[i].sr})
		if err == nil && len(raw) <= quicmedia.MaxRTPDatagram {
			srFwds[i].mc.SendRTCP(raw)
		}
	}
}

func (s *sessionMediaSink) OnStats(snap quicmedia.StatsSnapshot) {
	tracks := make([]QST1TrackSnapshot, len(snap.Report.Tracks))
	for i, tr := range snap.Report.Tracks {
		tracks[i] = QST1TrackSnapshot{tr.TrackID, tr.SourceEpoch, tr.PlayedMs, tr.ConcealedMs, tr.Underruns, tr.BufferMs, tr.PacketsLost, tr.PacketsRecovered}
	}
	qst := &QST1Snapshot{
		snap.Report.Seq, snap.Report.Final, math.Round(float64(snap.RTT.Microseconds())/10.0) / 100.0,
		snap.AttachmentGen, snap.Report.MaxGlitchMs, snap.Report.UplinkDrops, tracks, time.Now().UTC().Format(time.RFC3339),
	}
	s.hub.mu.Lock()
	if !s.sess.closed && s.sess.conn != nil && s.sess.conn.id == s.connID {
		s.sess.lastQST1, s.sess.lastStatsAt = qst, time.Now()
	}
	s.hub.mu.Unlock()
}

func (s *sessionMediaSink) OnEphemeral(frame []byte) {
	ce, err := piccolo.DecodeCustomEvent(frame, false)
	if err != nil {
		return
	}
	s.hub.mu.Lock()
	active := !s.sess.closed && s.sess.conn != nil && s.sess.conn.id == s.connID
	s.hub.mu.Unlock()
	if active {
		s.hub.handleCustomEvent(s.sess, ce, false)
	}
}

type meterFrame struct {
	data [quicmedia.MaxRTPDatagram]byte
	n    int
}

func (s *Session) queueMeterLocked(h *Hub, payload []byte) {
	select {
	case <-h.stopCh:
		return
	default:
	}
	if s.meter == nil {
		ch := make(chan meterFrame, 4)
		s.meter = ch
		h.wg.Add(1)
		go s.runMeter(h, ch)
	}
	var frame meterFrame
	frame.n = copy(frame.data[:], payload)
	select {
	case s.meter <- frame:
	default: // Drop this sample when metering falls behind forwarding.
	}
}

func (s *Session) runMeter(h *Hub, ch chan meterFrame) {
	defer h.wg.Done()
	dec, err := gopus.NewDecoder(gopus.DefaultDecoderConfig(audioSampleRate, audioChannels))
	if err != nil {
		h.mu.Lock()
		if s.meter == ch {
			s.meter = nil
		}
		h.mu.Unlock()
		return
	}
	var pcm [5760]float32
	for {
		select {
		case <-h.stopCh:
			return
		case frame, ok := <-ch:
			if !ok {
				return
			}
			n, err := dec.Decode(frame.data[:frame.n], pcm[:])
			if err != nil || n <= 0 {
				continue
			}
			var sumSq float64
			for _, v := range pcm[:n] {
				sumSq += float64(v) * float64(v)
			}
			level := rmsToLevel5Bit(math.Sqrt(sumSq / float64(n)))
			h.mu.Lock()
			if !s.closed && !s.muted && !s.selfMuted {
				s.audioLevel.Store(uint32(level))
				s.lastAudioNs.Store(time.Now().UnixNano())
			}
			h.mu.Unlock()
		}
	}
}

func rmsToLevel5Bit(rms float64) uint8 {
	if rms <= 1e-4 {
		return 0
	}
	db := 20 * math.Log10(rms)
	return uint8(min(31, max(0, int(math.Round(((db+60)/60)*31)))))
}

func (h *Hub) wakeTelemetry() {
	select {
	case h.telemetryWake <- struct{}{}:
	default:
	}
}

func (h *Hub) telemetryLoop() {
	defer h.wg.Done()
	t := time.NewTicker(telemetryInterval)
	defer t.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case <-t.C:
			h.emitTelemetryTick()
		case <-h.telemetryWake:
			h.emitTelemetryTick()
		}
	}
}

func qualityTo2Bit(override string) uint8 {
	switch override {
	case "poor":
		return 0
	case "fair":
		return 1
	case "good":
		return 2
	default:
		return 3
	}
}

type telePart struct {
	ParticipantID uint32 `json:"participant_id"`
	ConnQuality   uint8  `json:"conn_quality"`
	IsSpeaking    bool   `json:"is_speaking"`
	AudioLevel    uint8  `json:"audio_level"`
}

func (h *Hub) emitTelemetryTick() {
	now := time.Now()
	h.mu.Lock()
	for _, s := range h.sessions {
		if s.conn == nil && !s.detachedAt.IsZero() && now.Sub(s.detachedAt) > resumeTTLSeconds*time.Second {
			if d := h.removeSessionLocked(s); d != nil {
				go d.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_REPLACED)
			}
			continue
		}
		// QUIC and WebSocket links are probed; raw TCP has no ping, so track inbound bytes or stats reports.
		if s.conn != nil && s.conn.transport == "tcp" {
			last := s.lastStatsAt
			if s.conn.lastRead != nil {
				if ns := s.conn.lastRead.Load(); ns > 0 {
					if lr := time.Unix(0, ns); lr.After(last) {
						last = lr
					}
				}
			}
			if last.IsZero() {
				s.lastStatsAt = now
			} else if now.Sub(last) > peerTimeout {
				go s.conn.closeNow()
			}
		}
	}
	connQ := qualityTo2Bit(h.qualityOverride)
	parts := make([]telePart, 0, len(h.sessions))
	var domID uint32
	var domLevel uint8
	var deliveries []*activeConn
	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		level, speaking := s.currentAudioState(now)
		if speaking && level > domLevel {
			domLevel, domID = level, s.participantID
		}
		parts = append(parts, telePart{s.participantID, connQ, speaking, level})
		if s.conn != nil {
			deliveries = append(deliveries, s.conn)
		}
	}
	if len(deliveries) == 0 {
		h.mu.Unlock()
		return
	}
	slices.SortFunc(parts, func(a, b telePart) int {
		return cmp.Compare(a.ParticipantID, b.ParticipantID)
	})
	// Throttle unchanged or tiny level-only deltas to 1 Hz keepalive instead of 4 Hz chatter.
	significantChange := domID != h.lastTelemetryDom || len(parts) != len(h.lastTelemetryParts)
	if !significantChange {
		for i := range parts {
			a, b := parts[i], h.lastTelemetryParts[i]
			if a.ParticipantID != b.ParticipantID || a.ConnQuality != b.ConnQuality || a.IsSpeaking != b.IsSpeaking {
				significantChange = true
				break
			}
			diff := int(a.AudioLevel) - int(b.AudioLevel)
			if diff < 0 {
				diff = -diff
			}
			if diff >= 3 {
				significantChange = true
				break
			}
		}
	}
	if !significantChange && now.Sub(h.lastTelemetryAt) < time.Second {
		h.mu.Unlock()
		return
	}
	seq := h.telemetrySeq + 1
	if seq == 0 {
		seq = 1
	}
	h.mu.Unlock()
	b, err := json.Marshal(map[string]any{"seq": seq, "dominant_speaker_id": domID, "participants": parts})
	if err != nil || len(b) > piccolo.MaxUnreliableCustomEventData {
		return
	}
	raw, err := piccolo.EncodeCustomEventPayloadInto(nil, "call.telemetry", b, false)
	if err != nil {
		return
	}
	h.mu.Lock()
	h.telemetrySeq = seq
	h.lastTelemetryDom = domID
	h.lastTelemetryParts = parts
	h.lastTelemetryAt = now
	h.mu.Unlock()
	for _, c := range deliveries {
		if c.mc != nil {
			_ = c.mc.SendEphemeral(raw)
		}
	}
}

func (s *Session) currentAudioState(now time.Time) (uint8, bool) {
	last := s.lastAudioNs.Load()
	if s.muted || last == 0 || now.Sub(time.Unix(0, last)) > speakingHoldDuration {
		return 0, false
	}
	lvl := uint8(s.audioLevel.Load() & 0x1f)
	return lvl, lvl >= 4
}
