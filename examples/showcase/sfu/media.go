package main

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"slices"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/pion/rtcp"
	"github.com/thesyncim/gopus"
)

type sessionMediaSink struct {
	hub    *Hub
	sess   *Session
	connID uint64
}

func (s *sessionMediaSink) OnRTP(pkt []byte) {
	if len(pkt) <= quicmedia.MinRTP {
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
	var trackID uint32
	isRTX := false
	isRED := pt == quicmedia.REDPayloadType
	isOpus := pt == quicmedia.DefaultPayloadType || pt == 111 || isRED
	for _, tr := range s.sess.tracks {
		if tr == nil {
			continue
		}
		for _, l := range tr.Layers {
			if l == nil {
				continue
			}
			if l.RtxSsrc != 0 && l.RtxSsrc == srcSSRC {
				trackID = tr.TrackId
				isRTX = true
				break
			}
			if l.Ssrc == srcSSRC {
				trackID = tr.TrackId
				for _, enc := range tr.Encodings {
					if enc != nil && enc.Codec == piccolopb.CodecId_CODEC_ID_OPUS {
						if uint8(enc.PayloadType) == pt {
							isOpus = true
						}
						if enc.RedPayloadType != 0 && uint8(enc.RedPayloadType) == pt {
							isRED = true
							isOpus = true
						}
					}
				}
				break
			}
		}
		if trackID != 0 {
			break
		}
	}
	if trackID == 0 {
		for _, tr := range s.sess.tracks {
			if tr != nil && tr.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO {
				trackID = tr.TrackId
				for _, enc := range tr.Encodings {
					if enc != nil && enc.Codec == piccolopb.CodecId_CODEC_ID_OPUS && enc.RedPayloadType != 0 && uint8(enc.RedPayloadType) == pt {
						isRED = true
						isOpus = true
					}
				}
				break
			}
		}
	}
	pubPID := s.sess.participantID
	var targets []fwd
	if trackID != 0 {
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
	}
	h.mu.Unlock()

	if trackID != 0 && !isRTX {
		seq := binary.BigEndian.Uint16(pkt[2:4])
		s.sess.dedupMu.Lock()
		if s.sess.uplinkDedup == nil {
			s.sess.uplinkDedup = make(map[uint32]*quicmedia.RTPSeqDedup)
		}
		d := s.sess.uplinkDedup[trackID]
		if d == nil {
			d = &quicmedia.RTPSeqDedup{}
			s.sess.uplinkDedup[trackID] = d
		}
		allow := d.Allow(seq)
		s.sess.dedupMu.Unlock()
		if !allow {
			h.uplinkDupsDeduped.Add(1)
			return
		}
	}
	s.sess.txPackets.Add(1)
	s.sess.txBytes.Add(uint64(len(pkt)))
	if !isRTX {
		s.sess.updateUplinkJitter(binary.BigEndian.Uint32(pkt[4:8]), time.Now().UnixNano())
		if isOpus {
			meterPayload := payload
			if isRED {
				meterPayload = quicmedia.REDPrimaryPayload(payload)
			}
			if len(meterPayload) > 0 {
				s.sess.updateOpusLevel(meterPayload)
			}
		}
	}
	var scratch [quicmedia.MaxRTPDatagram]byte
	for _, t := range targets {
		sent := false
		if t.dstSSRC != 0 && t.dstSSRC != srcSSRC && len(pkt) <= len(scratch) {
			copy(scratch[:len(pkt)], pkt)
			binary.BigEndian.PutUint32(scratch[8:12], t.dstSSRC)
			sent = t.mc.SendRTP(scratch[:len(pkt)])
		} else {
			sent = t.mc.SendRTP(pkt)
		}
		if sent && t.peer != nil {
			t.peer.rxPackets.Add(1)
			t.peer.rxBytes.Add(uint64(len(pkt)))
		}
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
	var fwds []nackFwd
	var rrFwds []rrFwd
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
			}
		}
		return nil, 0
	}
	for _, p := range pkts {
		switch msg := p.(type) {
		case *rtcp.TransportLayerNack:
			if msg == nil || msg.MediaSSRC == 0 {
				continue
			}
			pub, pubSSRC := resolvePublisher(msg.MediaSSRC)
			if pub != nil && pub.conn != nil && pub.conn.mc != nil && pubSSRC != 0 {
				fwd := *msg
				fwd.MediaSSRC = pubSSRC
				fwd.Nacks = append([]rtcp.NackPair(nil), msg.Nacks...)
				fwds = append(fwds, nackFwd{mc: pub.conn.mc, nack: fwd})
			}
		case *rtcp.ReceiverReport:
			if msg == nil {
				continue
			}
			for _, rb := range msg.Reports {
				pub, pubSSRC := resolvePublisher(rb.SSRC)
				if pub != nil && pub.conn != nil && pub.conn.mc != nil && pubSSRC != 0 {
					fwdBlock := rb
					fwdBlock.SSRC = pubSSRC
					rrFwds = append(rrFwds, rrFwd{mc: pub.conn.mc, senderSSRC: msg.SSRC, block: fwdBlock})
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
		s.sess.lastQST1 = qst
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

func (s *Session) updateOpusLevel(payload []byte) {
	s.meterMu.Lock()
	defer s.meterMu.Unlock()
	if s.opusDec == nil {
		dec, err := gopus.NewDecoder(gopus.DefaultDecoderConfig(audioSampleRate, audioChannels))
		if err != nil {
			return
		}
		s.opusDec, s.pcmBuf = dec, make([]float32, 5760)
	}
	n, err := s.opusDec.Decode(payload, s.pcmBuf)
	if err != nil || n <= 0 {
		return
	}
	var sumSq float64
	for _, v := range s.pcmBuf[:n] {
		sumSq += float64(v) * float64(v)
	}
	s.audioLevel.Store(uint32(rmsToLevel5Bit(math.Sqrt(sumSq / float64(n)))))
	s.lastAudioNs.Store(time.Now().UnixNano())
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
			h.removeSessionLocked(s)
		}
	}
	if len(h.sessions) == 0 {
		h.mu.Unlock()
		return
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
		if a.ParticipantID < b.ParticipantID {
			return -1
		}
		if a.ParticipantID > b.ParticipantID {
			return 1
		}
		return 0
	})
	// Throttle unchanged idle telemetry to 1 Hz keepalive instead of 4 Hz chatter.
	if domID == h.lastTelemetryDom && slices.Equal(parts, h.lastTelemetryParts) && now.Sub(h.lastTelemetryAt) < time.Second {
		h.mu.Unlock()
		return
	}
	h.telemetrySeq++
	if h.telemetrySeq == 0 {
		h.telemetrySeq = 1
	}
	seq := h.telemetrySeq
	h.lastTelemetryDom = domID
	h.lastTelemetryParts = parts
	h.lastTelemetryAt = now
	h.mu.Unlock()
	b, err := json.Marshal(map[string]any{"seq": seq, "dominant_speaker_id": domID, "participants": parts})
	if err != nil || len(b) > piccolo.MaxUnreliableCustomEventData {
		return
	}
	raw, err := piccolo.EncodeCustomEventPayloadInto(nil, "call.telemetry", b, false)
	if err != nil {
		return
	}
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
