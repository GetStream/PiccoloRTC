package main

import (
	"cmp"
	"encoding/json"
	"io"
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
		nodes = append(nodes, nodeStatusJSON{n.id, n.Addr(), n.WSSURL(), nodeCounts[n.id]})
	}

	connQ := qualityTo2Bit(h.qualityOverride)
	sessions := make([]sessionStatusJSON, 0, len(h.sessions))
	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		level, speaking := s.currentAudioState(now)
		pubTracks := make([]publishedTrackJSON, 0, len(s.tracks))
		for _, tr := range s.tracks {
			if tr == nil {
				continue
			}
			var ssrc uint32
			if len(tr.Layers) > 0 && tr.Layers[0] != nil {
				ssrc = tr.Layers[0].Ssrc
			}
			pubTracks = append(pubTracks, publishedTrackJSON{tr.TrackId, tr.TrackType.String(), tr.Muted, tr.Paused, ssrc})
		}
		var qstCopy *QST1Snapshot
		if s.lastQST1 != nil {
			cp := *s.lastQST1
			if s.lastQST1.Tracks != nil {
				cp.Tracks = slices.Clone(s.lastQST1.Tracks)
			} else {
				cp.Tracks = []QST1TrackSnapshot{}
			}
			qstCopy = &cp
		}
		sessions = append(sessions, sessionStatusJSON{
			SessionID: s.sessionID, ParticipantID: s.participantID, UserID: s.userID,
			Name: s.name, Roles: slices.Clone(s.roles), Node: s.nodeID, Transport: s.transport,
			Generation: s.generation, Backstage: s.backstage, Muted: s.muted,
			Pinned: slices.Contains(h.pins, s.participantID), CanPublishAudio: s.canPublishAudio,
			AudioLevel: level, IsSpeaking: speaking, ConnQuality: connQ,
			PublishedTracks: pubTracks, LastQST1: qstCopy,
		})
	}
	slices.SortFunc(sessions, func(a, b sessionStatusJSON) int { return cmp.Compare(a.ParticipantID, b.ParticipantID) })

	pending := make([]*PendingPermission, 0, len(h.pendingPermissions))
	for _, p := range h.pendingPermissions {
		cp := *p
		pending = append(pending, &cp)
	}
	slices.SortFunc(pending, func(a, b *PendingPermission) int { return cmp.Compare(a.ParticipantID, b.ParticipantID) })

	return statusResponseJSON{h.callCID, nodes, h.qualityOverride, sessions, pending}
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
		if !decodeJSON(w, r, &req) {
			return
		}
		if req.SessionID == "" || req.Target == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session_id and target are required"})
			return
		}
		req.Transport = cmp.Or(req.Transport, "quic")
		targetURL, err := hub.MigrateSession(req.SessionID, req.Target, req.Transport)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true, "session_id": req.SessionID, "target": req.Target, "transport": req.Transport, "url": targetURL,
		})
	})
	sessionAction := func(fn func(string, string) error) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				SessionID string `json:"session_id"`
				Action    string `json:"action"`
			}
			if !decodeJSON(w, r, &req) {
				return
			}
			if req.SessionID == "" || req.Action == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "session_id and action are required"})
				return
			}
			if err := fn(req.SessionID, req.Action); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "session_id": req.SessionID, "action": req.Action})
		}
	}
	mux.HandleFunc("POST /moderate", sessionAction(hub.ModerateSession))
	mux.HandleFunc("POST /permission", sessionAction(hub.HandlePermission))
	mux.HandleFunc("POST /quality", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Level string `json:"level"`
		}
		if !decodeJSON(w, r, &req) {
			return
		}
		if err := hub.SetQualityOverride(req.Level); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "level": req.Level})
	})
	return mux
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(dst); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
