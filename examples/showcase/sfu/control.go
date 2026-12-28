package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

type nodeStatusJSON struct {
	ID               string `json:"id"`
	Addr             string `json:"addr"`
	WSSURL           string `json:"wss_url"`
	SessionCount     int    `json:"session_count"`
	ReplicatedTracks int    `json:"replicated_tracks"`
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
	Connected       bool                 `json:"connected"`
	Node            string               `json:"node"`
	Transport       string               `json:"transport"`
	Generation      uint32               `json:"generation"`
	Backstage       bool                 `json:"backstage"`
	Muted           bool                 `json:"muted"`
	ModeratorMuted  bool                 `json:"moderator_muted"`
	Pinned          bool                 `json:"pinned"`
	CanPublishAudio bool                 `json:"can_publish_audio"`
	AudioLevel      uint8                `json:"audio_level"`
	IsSpeaking      bool                 `json:"is_speaking"`
	ConnQuality     uint8                `json:"conn_quality"`
	RxBytes         uint64               `json:"rx_bytes"`
	TxBytes         uint64               `json:"tx_bytes"`
	RxPackets       uint64               `json:"rx_packets"`
	TxPackets       uint64               `json:"tx_packets"`
	UplinkJitterMs  float64              `json:"uplink_jitter_ms"`
	PublishedTracks []publishedTrackJSON `json:"published_tracks"`
	LastQST1        *QST1Snapshot        `json:"last_qst1"`
}

type statusResponseJSON struct {
	CallCID            string               `json:"call_cid"`
	Nodes              []nodeStatusJSON     `json:"nodes"`
	QualityOverride    string               `json:"quality_override"`
	Sessions           []sessionStatusJSON  `json:"sessions"`
	PendingPermissions []*PendingPermission `json:"pending_permissions"`
	Continuity         continuityStatusJSON `json:"continuity"`
}

func (h *Hub) StatusSnapshot() statusResponseJSON {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()

	counts := make(map[string]int, len(h.nodes))
	sessions := make([]sessionStatusJSON, 0, len(h.sessions))
	connQ := qualityTo2Bit(h.qualityOverride)
	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		counts[s.nodeID]++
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
			cp.Tracks = slices.Clone(s.lastQST1.Tracks)
			if cp.Tracks == nil {
				cp.Tracks = []QST1TrackSnapshot{}
			}
			qstCopy = &cp
		}
		sessions = append(sessions, sessionStatusJSON{
			s.sessionID, s.participantID, s.userID, s.name, slices.Clone(s.roles),
			s.conn != nil, s.nodeID, s.transport, s.generation, s.backstage, s.muted || s.selfMuted, s.muted,
			slices.Contains(h.pins, s.participantID), s.canPublishAudio,
			level, speaking, connQ,
			s.rxBytes.Load(), s.txBytes.Load(), s.rxPackets.Load(), s.txPackets.Load(), s.currentUplinkJitterMs(),
			pubTracks, qstCopy,
		})
	}
	slices.SortFunc(sessions, func(a, b sessionStatusJSON) int { return cmp.Compare(a.ParticipantID, b.ParticipantID) })

	nodes := make([]nodeStatusJSON, 0, len(h.nodeOrder))
	for _, id := range h.nodeOrder {
		n := h.nodes[id]
		nodes = append(nodes, nodeStatusJSON{n.id, n.Addr(), n.WSSURL(), counts[n.id], len(n.replicatedTracks)})
	}
	pending := make([]*PendingPermission, 0, len(h.pendingPermissions))
	for _, p := range h.pendingPermissions {
		cp := *p
		pending = append(pending, &cp)
	}
	slices.SortFunc(pending, func(a, b *PendingPermission) int { return cmp.Compare(a.ParticipantID, b.ParticipantID) })

	return statusResponseJSON{
		h.callCID, nodes, h.qualityOverride, sessions, pending,
		continuityStatusJSON{h.prewarmsCompleted.Load(), h.migrationsCompleted.Load(), h.uplinkDupsDeduped.Load()},
	}
}

func sameOriginControl(r *http.Request) bool {
	if sfs := r.Header.Get("Sec-Fetch-Site"); sfs != "" && sfs != "same-origin" && sfs != "none" {
		return false
	}
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true
	}
	if len(origins) != 1 {
		return false
	}
	u, err := url.Parse(origins[0])
	if err != nil || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	var defaultPort string
	switch strings.ToLower(u.Scheme) {
	case "http":
		defaultPort = "80"
	case "https":
		defaultPort = "443"
	default:
		return false
	}
	if strings.EqualFold(u.Scheme, "https") != (r.TLS != nil) {
		return false
	}
	normOrigin, ok1 := normalizeHostPort(u.Host, defaultPort)
	normHost, ok2 := normalizeHostPort(r.Host, defaultPort)
	return ok1 && ok2 && normOrigin == normHost
}

func newControlHandler(hub *Hub, ca *devCA) http.Handler {
	mux := http.NewServeMux()
	jsonPost := func(pattern string, fn func(r *http.Request) (any, error)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if !sameOriginControl(r) {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
			typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || typ != "application/json" || len(r.Header.Values("Content-Type")) != 1 {
				http.Error(w, "expected application/json", http.StatusUnsupportedMediaType)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
			res, err := fn(r)
			if err != nil {
				status := http.StatusBadRequest
				var maxErr *http.MaxBytesError
				if errors.As(err, &maxErr) {
					status = http.StatusRequestEntityTooLarge
				}
				writeJSON(w, status, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, res)
		})
	}
	decode := func(r *http.Request, dst any) error {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				return err
			}
			return errInvalidJSON
		}
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return errInvalidJSON
		}
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if dec.Decode(dst) != nil || dec.Decode(&struct{}{}) != io.EOF {
			return errInvalidJSON
		}
		return nil
	}
	sessionAction := func(fn func(string, string) error) func(*http.Request) (any, error) {
		return func(r *http.Request) (any, error) {
			var req struct {
				SessionID string `json:"session_id"`
				Action    string `json:"action"`
			}
			if err := decode(r, &req); err != nil {
				return nil, err
			}
			if req.SessionID == "" || req.Action == "" {
				return nil, errMissingSessionAction
			}
			if err := fn(req.SessionID, req.Action); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "session_id": req.SessionID, "action": req.Action}, nil
		}
	}

	mux.HandleFunc("GET /ca.der", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/pkix-cert")
		_, _ = w.Write(ca.CADER())
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, hub.StatusSnapshot())
	})
	jsonPost("POST /migrate", func(r *http.Request) (any, error) {
		var req struct {
			SessionID string `json:"session_id"`
			Target    string `json:"target"`
			Transport string `json:"transport"`
		}
		if err := decode(r, &req); err != nil {
			return nil, err
		}
		if req.SessionID == "" || req.Target == "" {
			return nil, errMissingSessionTarget
		}
		req.Transport = cmp.Or(req.Transport, "quic")
		u, err := hub.MigrateSession(req.SessionID, req.Target, req.Transport)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "session_id": req.SessionID, "target": req.Target, "transport": req.Transport, "url": u}, nil
	})
	jsonPost("POST /drain", func(r *http.Request) (any, error) {
		var req struct {
			Node      string `json:"node"`
			Transport string `json:"transport"`
		}
		if err := decode(r, &req); err != nil {
			return nil, err
		}
		if req.Node == "" {
			return nil, errMissingNode
		}
		req.Transport = cmp.Or(req.Transport, "auto")
		assignments, err := hub.DrainNode(req.Node, req.Transport)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "node": req.Node, "assignments": assignments}, nil
	})
	jsonPost("POST /moderate", sessionAction(hub.ModerateSession))
	jsonPost("POST /permission", sessionAction(hub.HandlePermission))
	jsonPost("POST /drop", func(r *http.Request) (any, error) {
		var req struct {
			SessionID string `json:"session_id"`
		}
		if err := decode(r, &req); err != nil {
			return nil, err
		}
		if req.SessionID == "" {
			return nil, errMissingSessionID
		}
		if err := hub.DropSession(req.SessionID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "session_id": req.SessionID}, nil
	})
	jsonPost("POST /quality", func(r *http.Request) (any, error) {
		var req struct {
			Level string `json:"level"`
		}
		if err := decode(r, &req); err != nil {
			return nil, err
		}
		if err := hub.SetQualityOverride(req.Level); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "level": req.Level}, nil
	})
	return mux
}

type staticErr string

func (e staticErr) Error() string { return string(e) }

const (
	errInvalidJSON          staticErr = "invalid json"
	errMissingSessionID     staticErr = "session_id is required"
	errMissingSessionAction staticErr = "session_id and action are required"
	errMissingSessionTarget staticErr = "session_id and target are required"
	errMissingNode          staticErr = "node is required"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
