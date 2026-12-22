package main

import (
	"encoding/json"
	"net/http"
	"slices"
	"time"
)

type nodeStatusJSON struct {
	ID           string `json:"id"`
	Addr         string `json:"addr"`
	WSSURL       string `json:"wss_url"`
	SessionCount int    `json:"session_count"`
}

type publishedTrackJSON struct {
	TrackID   uint32 `json:"track_id"`
	TrackType string `json:"track_type"`
	Muted     bool   `json:"muted"`
	Paused    bool   `json:"paused"`
	SSRC      uint32 `json:"ssrc"`
}

type sessionStatusJSON struct {
	SessionID       string               `json:"session_id"`
	ParticipantID   uint32               `json:"participant_id"`
	UserID          string               `json:"user_id"`
	Name            string               `json:"name"`
	Roles           []string             `json:"roles"`
	Node            string               `json:"node"`
	Transport       string               `json:"transport"`
	Generation      uint32               `json:"generation"`
	Backstage       bool                 `json:"backstage"`
	Muted           bool                 `json:"muted"`
	Pinned          bool                 `json:"pinned"`
	CanPublishAudio bool                 `json:"can_publish_audio"`
	AudioLevel      uint8                `json:"audio_level"`
	IsSpeaking      bool                 `json:"is_speaking"`
	ConnQuality     uint8                `json:"conn_quality"`
	PublishedTracks []publishedTrackJSON `json:"published_tracks"`
	LastQST1        *QST1Snapshot        `json:"last_qst1"`
}

type statusResponseJSON struct {
	CallCID            string               `json:"call_cid"`
	Nodes              []nodeStatusJSON     `json:"nodes"`
	QualityOverride    string               `json:"quality_override"`
	Sessions           []sessionStatusJSON  `json:"sessions"`
	PendingPermissions []*PendingPermission `json:"pending_permissions"`
}

func (h *Hub) StatusSnapshot() statusResponseJSON {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()

	nodeCounts := make(map[string]int, len(h.nodes))
	for _, s := range h.sessions {
		if !s.closed {
			nodeCounts[s.nodeID]++
		}
	}

	nodes := make([]nodeStatusJSON, 0, len(h.nodeOrder))
	for _, id := range h.nodeOrder {
		n := h.nodes[id]
		nodes = append(nodes, nodeStatusJSON{
			ID:           n.id,
			Addr:         n.Addr(),
			WSSURL:       n.WSSURL(),
			SessionCount: nodeCounts[n.id],
		})
	}

	connQ := qualityTo2Bit(h.qualityOverride)
	sessions := make([]sessionStatusJSON, 0, len(h.sessions))
	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		level, speaking := s.currentAudioState(now)
		roles := make([]string, len(s.roles))
		copy(roles, s.roles)

		pubTracks := make([]publishedTrackJSON, 0, len(s.tracks))
		for _, tr := range s.tracks {
			if tr == nil {
				continue
			}
			var ssrc uint32
			if len(tr.Layers) > 0 && tr.Layers[0] != nil {
				ssrc = tr.Layers[0].Ssrc
			}
			pubTracks = append(pubTracks, publishedTrackJSON{
				TrackID:   tr.TrackId,
				TrackType: tr.TrackType.String(),
				Muted:     tr.Muted,
				Paused:    tr.Paused,
				SSRC:      ssrc,
			})
		}

		var qstCopy *QST1Snapshot
		if s.lastQST1 != nil {
			cp := *s.lastQST1
			if s.lastQST1.Tracks != nil {
				cp.Tracks = make([]QST1TrackSnapshot, len(s.lastQST1.Tracks))
				copy(cp.Tracks, s.lastQST1.Tracks)
			} else {
				cp.Tracks = []QST1TrackSnapshot{}
			}
			qstCopy = &cp
		}

		sessions = append(sessions, sessionStatusJSON{
			SessionID:       s.sessionID,
			ParticipantID:   s.participantID,
			UserID:          s.userID,
			Name:            s.name,
			Roles:           roles,
			Node:            s.nodeID,
			Transport:       s.transport,
			Generation:      s.generation,
			Backstage:       s.backstage,
			Muted:           s.muted,
			Pinned:          slices.Contains(h.pins, s.participantID),
			CanPublishAudio: s.canPublishAudio,
			AudioLevel:      level,
			IsSpeaking:      speaking,
			ConnQuality:     connQ,
			PublishedTracks: pubTracks,
			LastQST1:        qstCopy,
		})
	}
	slices.SortFunc(sessions, func(a, b sessionStatusJSON) int {
		if a.ParticipantID < b.ParticipantID {
			return -1
		}
		if a.ParticipantID > b.ParticipantID {
			return 1
		}
		return 0
	})

	pending := make([]*PendingPermission, 0, len(h.pendingPermissions))
	for _, p := range h.pendingPermissions {
		cp := *p
		pending = append(pending, &cp)
	}
	slices.SortFunc(pending, func(a, b *PendingPermission) int {
		if a.ParticipantID < b.ParticipantID {
			return -1
		}
		if a.ParticipantID > b.ParticipantID {
			return 1
		}
		return 0
	})

	return statusResponseJSON{
		CallCID:            h.callCID,
		Nodes:              nodes,
		QualityOverride:    h.qualityOverride,
		Sessions:           sessions,
		PendingPermissions: pending,
	}
}

func newControlHandler(hub *Hub, ca *devCA) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /ca.der", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/pkix-cert")
		_, _ = w.Write(ca.CADER())
	})

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, hub.StatusSnapshot())
	})

	mux.HandleFunc("POST /migrate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SessionID string `json:"session_id"`
			Target    string `json:"target"`
			Transport string `json:"transport"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if req.SessionID == "" || req.Target == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session_id and target are required"})
			return
		}
		if req.Transport == "" {
			req.Transport = "quic"
		}
		targetURL, err := hub.MigrateSession(req.SessionID, req.Target, req.Transport)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"session_id": req.SessionID,
			"target":     req.Target,
			"transport":  req.Transport,
			"url":        targetURL,
		})
	})

	mux.HandleFunc("POST /moderate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SessionID string `json:"session_id"`
			Action    string `json:"action"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if req.SessionID == "" || req.Action == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session_id and action are required"})
			return
		}
		if err := hub.ModerateSession(req.SessionID, req.Action); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"session_id": req.SessionID,
			"action":     req.Action,
		})
	})

	mux.HandleFunc("POST /permission", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SessionID string `json:"session_id"`
			Action    string `json:"action"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if req.SessionID == "" || req.Action == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session_id and action are required"})
			return
		}
		if err := hub.HandlePermission(req.SessionID, req.Action); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         true,
			"session_id": req.SessionID,
			"action":     req.Action,
		})
	})

	mux.HandleFunc("POST /quality", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Level string `json:"level"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if err := hub.SetQualityOverride(req.Level); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":    true,
			"level": req.Level,
		})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
