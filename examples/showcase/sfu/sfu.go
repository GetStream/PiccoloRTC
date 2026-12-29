package main

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"google.golang.org/protobuf/proto"
)

const (
	// Keep the full telemetry roster within the 1100 byte event budget.
	maxParticipants      = 12
	maxTracks            = 8
	maxTrackLayers       = 8
	maxTrackEncodings    = 8
	maxSubscriptions     = maxParticipants * maxTracks
	defaultCallCID       = "default:piccolo-showcase"
	resumeTTLSeconds     = 20             // how long a disconnected session stays resumable
	resumeTokenLifetime  = 24 * time.Hour // tokens are only refreshed on attach, so they must outlive the call
	telemetryInterval    = 250 * time.Millisecond
	writeQueueCap        = 128
	speakingHoldDuration = 600 * time.Millisecond
	audioSampleRate      = 48000
	audioChannels        = 1
	audioFrameSamples    = 960
)

type vtFrame interface {
	SizeVT() int
	MarshalToSizedBufferVT([]byte) (int, error)
}

type Hub struct {
	callCID       string
	startedAtUnix uint32
	resumeKey     [32]byte

	mu                 sync.Mutex
	nodes              map[string]*SFUNode
	nodeOrder          []string
	version            uint32
	nextParticipantID  uint32
	nextSessionSeq     uint64
	nextConnID         uint64
	telemetrySeq       uint32
	lastTelemetryDom   uint32
	lastTelemetryParts []telePart
	lastTelemetryAt    time.Time
	pins               []uint32
	qualityOverride    string
	sessions           map[string]*Session
	pendingPermissions map[string]*PendingPermission

	migrateHintMu sync.RWMutex
	migrateHint   func(sessionID, transport string)

	telemetryWake chan struct{}
	stopCh        chan struct{}
	wg            sync.WaitGroup
	once          sync.Once

	coordinator         Coordinator
	replicator          StreamReplicator
	prewarmsCompleted   atomic.Uint64
	migrationsCompleted atomic.Uint64
	uplinkDupsDeduped   atomic.Uint64
}

type SFUNode struct {
	id               string
	epoch            uint32
	hub              *Hub
	ln               *nodeListener
	replicatedTracks map[string]uint32
}

func (n *SFUNode) ID() string     { return n.id }
func (n *SFUNode) Addr() string   { return n.ln.Addr() }
func (n *SFUNode) WSSURL() string { return "wss://" + n.ln.Addr() + wsSignalPath }

type PendingPermission struct {
	SessionID     string `json:"session_id"`
	ParticipantID uint32 `json:"participant_id"`
	UserID        string `json:"user_id"`
	Name          string `json:"name"`
	Reason        string `json:"reason"`
	RequestedAt   string `json:"requested_at"`
}

type QST1TrackSnapshot struct {
	TrackID          uint32 `json:"track_id"`
	SourceEpoch      uint32 `json:"source_epoch"`
	PlayedMs         uint32 `json:"played_ms"`
	ConcealedMs      uint32 `json:"concealed_ms"`
	Underruns        uint32 `json:"underruns"`
	BufferMs         uint32 `json:"buffer_ms"`
	PacketsLost      uint32 `json:"packets_lost"`
	PacketsRecovered uint32 `json:"packets_recovered"`
}

type QST1Snapshot struct {
	Seq           uint64              `json:"seq"`
	Final         bool                `json:"final"`
	RTTMs         float64             `json:"rtt_ms"`
	AttachmentGen uint32              `json:"attachment_gen"`
	MaxGlitchMs   uint32              `json:"max_glitch_ms"`
	UplinkDrops   uint32              `json:"uplink_drops"`
	Tracks        []QST1TrackSnapshot `json:"tracks"`
	ReceivedAt    string              `json:"received_at"`
}

type Session struct {
	sessionID       string
	participantID   uint32
	userID          string
	name            string
	roles           []string
	custom          []byte
	joinedAtOffset  uint32
	nodeID          string
	transport       string
	generation      uint32
	backstage       bool
	muted           bool // by a moderator; blocks forwarding
	selfMuted       bool // as last declared by the client
	canPublishAudio bool
	tracks          []*piccolopb.Track
	explicitSubs    []*piccolopb.TrackSubscription
	inbound         map[uint32]*piccolopb.InboundTrack
	nextReceiverID  uint32
	lastQST1        *QST1Snapshot
	resumeToken     []byte
	conn            *activeConn
	drainingConn    *activeConn
	drainingTimer   *time.Timer
	detachedAt      time.Time
	lastStatsAt     time.Time
	closed          bool

	dedup               map[uint32]dedupEntry
	dedupSeq            uint64
	inferredIngressSSRC map[uint32]uint32
	nackCoalesce        map[nackKey]time.Time
	meter               chan meterFrame
	audioLevel          atomic.Uint32
	lastAudioNs         atomic.Int64

	txBytes   atomic.Uint64
	txPackets atomic.Uint64
	rxBytes   atomic.Uint64
	rxPackets atomic.Uint64

	jitterMu       sync.Mutex
	hasLastRTP     bool
	lastRTPTransit float64
	uplinkJitter   float64
}

func NewHub(callCID, addrA, addrB string, ca *devCA, extraAddrs ...string) (*Hub, error) {
	h := &Hub{
		callCID: cmp.Or(callCID, defaultCallCID), startedAtUnix: uint32(time.Now().Unix()),
		nodes: make(map[string]*SFUNode, 2+len(extraAddrs)), sessions: make(map[string]*Session),
		pendingPermissions: make(map[string]*PendingPermission),
		telemetryWake:      make(chan struct{}, 1), stopCh: make(chan struct{}),
		coordinator: NewLoadBalancedCoordinator(), replicator: LocalStreamReplicator{},
	}
	if _, err := rand.Read(h.resumeKey[:]); err != nil {
		return nil, fmt.Errorf("generate resume key: %w", err)
	}
	for i, addr := range append([]string{addrA, addrB}, extraAddrs...) {
		if addr == "" {
			continue
		}
		id := fmt.Sprintf("sfu-%c", 'a'+i)
		node := &SFUNode{id: id, epoch: uint32(i + 1), hub: h, replicatedTracks: make(map[string]uint32)}
		ln, err := startNodeListener(node, addr, ca)
		if err != nil {
			h.Close()
			return nil, err
		}
		node.ln = ln
		h.nodes[id], h.nodeOrder = node, append(h.nodeOrder, id)
	}
	h.wg.Add(1)
	go h.telemetryLoop()
	return h, nil
}

func (h *Hub) Node(id string) *SFUNode { h.mu.Lock(); defer h.mu.Unlock(); return h.nodes[id] }
func (h *Hub) SetMigrateHint(fn func(string, string)) {
	h.migrateHintMu.Lock()
	h.migrateHint = fn
	h.migrateHintMu.Unlock()
}

func (h *Hub) Close() {
	h.once.Do(func() {
		close(h.stopCh)
		h.mu.Lock()
		var conns []*activeConn
		for _, s := range h.sessions {
			if s.meter != nil {
				close(s.meter)
				s.meter = nil
			}
			if s.drainingTimer != nil {
				s.drainingTimer.Stop()
				s.drainingTimer = nil
			}
			for _, cp := range []**activeConn{&s.drainingConn, &s.conn} {
				if *cp != nil {
					conns = append(conns, *cp)
					*cp = nil
				}
			}
		}
		var nodes []*SFUNode
		for _, id := range h.nodeOrder {
			if n := h.nodes[id]; n != nil {
				nodes = append(nodes, n)
			}
		}
		h.mu.Unlock()
		h.wg.Wait()
		for _, c := range conns {
			c.closeNow()
		}
		for _, n := range nodes {
			n.ln.Close()
		}
	})
}

const maxTrackStringBytes = 256

func validTrackLimits(tracks []*piccolopb.Track) bool {
	for _, tr := range tracks {
		if tr == nil {
			continue
		}
		if len(tr.Layers) > maxTrackLayers || len(tr.Encodings) > maxTrackEncodings {
			return false
		}
		for _, l := range tr.Layers {
			if l != nil && len(l.Rid) > maxTrackStringBytes {
				return false
			}
		}
		for _, enc := range tr.Encodings {
			if enc != nil && len(enc.Fmtp) > maxTrackStringBytes {
				return false
			}
		}
	}
	return true
}

func (h *Hub) handleAttach(node *SFUNode, ac *activeConn, att *piccolopb.Attach) (*Session, piccolopb.CloseCode) {
	if att.Generation == 0 || att.E2Ee || len(att.GetActiveTracks().GetTracks()) > maxTracks || !validTrackLimits(att.GetActiveTracks().GetTracks()) || len(att.GetSubscribe().GetSubscriptions()) > maxSubscriptions {
		return nil, piccolopb.CloseCode_CLOSE_CODE_INVALID
	}
	switch mode := att.Mode.(type) {
	case *piccolopb.Attach_Join:
		return h.handleJoin(node, ac, att, mode.Join)
	case *piccolopb.Attach_Resume:
		return h.handleResume(node, ac, att, mode.Resume)
	default:
		return nil, piccolopb.CloseCode_CLOSE_CODE_INVALID
	}
}

func (h *Hub) applyAttachUpdatesLocked(sess *Session, att *piccolopb.Attach, forceChanged bool) (bool, []*piccolopb.RemoteMute, uint32) {
	changed := forceChanged
	var remoteMutes []*piccolopb.RemoteMute
	if att.ActiveTracks != nil || forceChanged {
		accepted, mutes := h.filterTracksLocked(sess, att.GetActiveTracks().GetTracks())
		remoteMutes = mutes
		if forceChanged || !tracksEqual(sess.tracks, accepted) {
			sess.tracks, changed = accepted, true
			clear(sess.inferredIngressSSRC)
		}
	}
	if att.Subscribe != nil {
		sess.explicitSubs = cloneSubs(att.Subscribe.Subscriptions)
	}
	if changed {
		h.version++
	}
	return changed, remoteMutes, h.version
}

func (h *Hub) handleJoin(node *SFUNode, ac *activeConn, att *piccolopb.Attach, join *piccolopb.Join) (*Session, piccolopb.CloseCode) {
	if join == nil || len(join.UnifiedSessionId) > 256 || len(join.Token) > 16<<10 || strings.ContainsRune(join.UnifiedSessionId, ':') {
		return nil, piccolopb.CloseCode_CLOSE_CODE_INVALID
	}
	userID, name, roles, custom := parseJoinIdentity(join.Token)
	h.mu.Lock()
	if len(h.sessions) >= maxParticipants {
		h.mu.Unlock()
		return nil, piccolopb.CloseCode_CLOSE_CODE_CALL_FULL
	}
	h.nextSessionSeq++
	if userID == "" {
		userID = fmt.Sprintf("guest-%d", h.nextSessionSeq)
	}
	if name == "" {
		name = userID
		if userID == "aria" {
			name = "Aria (Go SDK)"
		}
	}
	if len(roles) == 0 {
		roles = []string{"participant"}
		if userID == "aria" {
			roles = []string{"host"}
		}
	}
	sid := join.UnifiedSessionId
	if sid == "" || strings.ContainsRune(sid, '|') || h.sessions[sid] != nil {
		for {
			sid = fmt.Sprintf("sess-%s-%d", sanitizeID(userID), h.nextSessionSeq)
			if h.sessions[sid] == nil {
				break
			}
			h.nextSessionSeq++
		}
	}
	h.nextParticipantID++
	var joinedOffset uint32
	if now := uint32(time.Now().Unix()); now > h.startedAtUnix {
		joinedOffset = now - h.startedAtUnix
	}
	sess := &Session{
		sessionID: sid, participantID: h.nextParticipantID, userID: userID, name: name,
		roles: roles, custom: custom, joinedAtOffset: joinedOffset,
		nodeID: node.id, transport: ac.transport, generation: att.Generation,
		canPublishAudio: !slices.Contains(roles, "listener"), inbound: make(map[uint32]*piccolopb.InboundTrack), conn: ac,
		lastStatsAt: time.Now(),
	}
	sess.resumeToken = h.issueResumeToken(sid)
	h.sessions[sid] = sess
	_, remoteMutes, ver := h.applyAttachUpdatesLocked(sess, att, true)
	h.finishAttachLocked(node, ac, sess, att.Generation, remoteMutes, true, ver)
	h.broadcastDeltaLocked(ver, []*Session{sess}, nil, false, sess.sessionID)
	if len(sess.tracks) > 0 {
		h.reconcileOtherInboundLocked(sess.sessionID)
	}
	h.mu.Unlock()
	h.wakeTelemetry()
	slog.Info("join", "node", node.id, "transport", ac.transport, "session", sess.sessionID, "user", sess.userID, "gen", att.Generation)
	return sess, piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED
}

func (h *Hub) handleResume(node *SFUNode, ac *activeConn, att *piccolopb.Attach, res *piccolopb.Resume) (*Session, piccolopb.CloseCode) {
	if res == nil || len(res.Token) == 0 {
		return nil, piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED
	}
	sid, ok := h.verifyResumeToken(res.Token)
	if !ok {
		return nil, piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED
	}
	h.mu.Lock()
	sess := h.sessions[sid]
	if sess == nil || sess.closed {
		h.mu.Unlock()
		return nil, piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED
	}
	if att.Generation <= sess.generation {
		h.mu.Unlock()
		return nil, piccolopb.CloseCode_CLOSE_CODE_STALE_GENERATION
	}

	oldConn, prevDrain, prevTimer := sess.conn, sess.drainingConn, sess.drainingTimer
	sess.drainingConn, sess.drainingTimer = nil, nil
	useOverlap := oldConn != nil && oldConn != ac && oldConn.mc != nil && ac.mc != nil
	if useOverlap {
		sess.drainingConn = oldConn
		drainRef := oldConn
		sess.drainingTimer = time.AfterFunc(handoverOverlapDuration, func() {
			h.mu.Lock()
			if sess.drainingConn != drainRef {
				h.mu.Unlock()
				return
			}
			sess.drainingConn, sess.drainingTimer = nil, nil
			h.mu.Unlock()
			drainRef.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_REPLACED)
		})
	}
	sess.conn, sess.detachedAt, sess.lastStatsAt = ac, time.Time{}, time.Now()
	sess.nodeID, sess.transport, sess.generation = node.id, ac.transport, att.Generation
	sess.resumeToken = h.issueResumeToken(sid)
	tracksChanged, remoteMutes, ver := h.applyAttachUpdatesLocked(sess, att, false)
	sendSnap := res.Epoch == 0 || res.Epoch != node.epoch || res.StateVersion != ver
	h.finishAttachLocked(node, ac, sess, att.Generation, remoteMutes, sendSnap, ver)
	if tracksChanged {
		h.broadcastDeltaLocked(ver, []*Session{sess}, nil, false, sess.sessionID)
		h.reconcileOtherInboundLocked(sess.sessionID)
	}
	coord := h.coordinator
	h.mu.Unlock()

	if prevTimer != nil {
		prevTimer.Stop()
	}
	if prevDrain != nil {
		go prevDrain.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
	if oldConn != nil && oldConn != ac && !useOverlap {
		go oldConn.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
	if coord != nil {
		coord.CommitMigration("", sess.sessionID, node.id)
	}
	h.migrationsCompleted.Add(1)
	h.wakeTelemetry()
	slog.Info("resume", "node", node.id, "transport", ac.transport, "session", sess.sessionID, "gen", att.Generation, "overlap", useOverlap)
	return sess, piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED
}

func (h *Hub) finishAttachLocked(node *SFUNode, ac *activeConn, sess *Session, gen uint32, remoteMutes []*piccolopb.RemoteMute, sendSnap bool, ver uint32) {
	inboundSnap, _ := h.reconcileInboundLocked(sess)
	if ac.mc != nil {
		ac.mc.SetSink(&sessionMediaSink{hub: h, sess: sess, connID: ac.id}, gen)
	}
	ac.sendEvent(piccolo.FrameAttached, &piccolopb.Attached{
		SessionId: sess.sessionID, ResumeToken: slices.Clone(sess.resumeToken),
		ResumeTtlSeconds: resumeTTLSeconds, SelfParticipantId: sess.participantID,
		Epoch: node.epoch, StartedAtUnix: h.startedAtUnix,
		SessionUpdate: &piccolopb.SessionUpdate{
			Grants: &piccolopb.CallGrants{CanPublishAudio: sess.canPublishAudio}, PublishOptions: mutedPublishOpts(sess.muted),
			RemoteMutes: remoteMutes, InboundTracks: inboundSnap, ResumeToken: slices.Clone(sess.resumeToken), ResumeTtlSeconds: resumeTTLSeconds,
		},
	})
	if sendSnap && !h.sendCallStateSnapshotLocked(ac, node.epoch, ver) {
		ac.closeNow()
	}
}

func mutedPublishOpts(muted bool) *piccolopb.PublishOptionList {
	if !muted {
		return nil
	}
	return &piccolopb.PublishOptionList{PublishOptions: []*piccolopb.PublishOption{{TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Paused: true}}}
}

func isAudioTrack(tr *piccolopb.Track) bool {
	return tr.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO || tr.TrackType == piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE_AUDIO
}

func trackSSRC(pub *Session, tr *piccolopb.Track) (ssrc, rtx uint32) {
	if len(tr.Layers) > 0 && tr.Layers[0] != nil {
		ssrc, rtx = tr.Layers[0].Ssrc, tr.Layers[0].RtxSsrc
	}
	if ssrc == 0 {
		ssrc = (pub.participantID << 16) | (tr.TrackId & 0xffff)
	}
	return ssrc, rtx
}

func (h *Hub) handlePublish(sess *Session, ac *activeConn, pub *piccolopb.Publish) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sess.closed || sess.conn != ac {
		return
	}
	if sess.muted && slices.ContainsFunc(pub.Tracks, func(tr *piccolopb.Track) bool { return tr != nil && isAudioTrack(tr) && !tr.Muted }) {
		sess.muted = false // like a host mute: participants may unmute themselves
	}
	accepted, remoteMutes := h.filterTracksLocked(sess, pub.Tracks)
	changed := !tracksEqual(sess.tracks, accepted)
	sess.tracks = accepted
	if changed {
		clear(sess.inferredIngressSSRC)
	}
	if len(remoteMutes) > 0 || changed {
		ac.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{PublishOptions: mutedPublishOpts(sess.muted), RemoteMutes: remoteMutes})
	}
	if changed {
		h.version++
		h.broadcastDeltaLocked(h.version, []*Session{sess}, nil, false, "")
		h.reconcileOtherInboundLocked(sess.sessionID)
	}
}

func (h *Hub) handleSubscribe(sess *Session, ac *activeConn, sub *piccolopb.Subscribe) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sess.closed || sess.conn != ac {
		return
	}
	sess.explicitSubs = cloneSubs(sub.Subscriptions)
	snap, _ := h.reconcileInboundLocked(sess)
	ac.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{InboundTracks: snap})
}

func (h *Hub) handleCustomEvent(sender *Session, ev piccolo.CustomEvent, reliable bool) {
	if piccolo.ValidateCustomEvent(ev.Name, ev.Data, reliable) != nil {
		return
	}
	if ev.Name == "metrics.ping" {
		h.mu.Lock()
		var conn *activeConn
		if !sender.closed {
			conn = sender.conn
		}
		h.mu.Unlock()
		if conn == nil {
			return
		}
		if reliable {
			conn.sendReliableCustomEvent("metrics.pong", ev.Data)
			return
		}
		raw, err := piccolo.EncodeCustomEventPayloadInto(nil, "metrics.pong", ev.Data, false)
		if err == nil && conn.mc != nil {
			_ = conn.mc.SendEphemeral(raw)
		}
		return
	}
	if reliable && ev.Name == "permission.request" {
		reason := "Requesting microphone access"
		var payload struct{ Reason string }
		if json.Unmarshal(ev.Data, &payload) == nil && strings.TrimSpace(payload.Reason) != "" {
			reason = strings.TrimSpace(payload.Reason)
		}
		h.mu.Lock()
		if !sender.closed {
			req := &PendingPermission{sender.sessionID, sender.participantID, sender.userID, sender.name, reason, time.Now().UTC().Format(time.RFC3339)}
			h.pendingPermissions[sender.sessionID] = req
			b, _ := json.Marshal(req)
			h.broadcastReliableEventLocked("permission.requested", b, "")
		}
		h.mu.Unlock()
		return
	}
	if reliable {
		h.mu.Lock()
		h.broadcastReliableEventLocked(ev.Name, ev.Data, sender.sessionID)
		h.mu.Unlock()
		return
	}
	raw, err := piccolo.EncodeCustomEventPayloadInto(nil, ev.Name, ev.Data, false)
	if err != nil {
		return
	}
	h.mu.Lock()
	var targets []*activeConn
	for _, s := range h.sessions {
		if !s.closed && s.sessionID != sender.sessionID && s.conn != nil {
			targets = append(targets, s.conn)
		}
	}
	h.mu.Unlock()
	for _, c := range targets {
		if c.mc != nil {
			_ = c.mc.SendEphemeral(raw)
		}
	}
}

func (h *Hub) handleLeave(sess *Session, ac *activeConn) {
	var drain *activeConn
	h.mu.Lock()
	if !sess.closed && sess.conn == ac {
		drain = h.removeSessionLocked(sess)
	}
	h.mu.Unlock()
	if drain != nil && drain != ac {
		go drain.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
}

func (h *Hub) detachConn(sess *Session, ac *activeConn) {
	var t *time.Timer
	h.mu.Lock()
	if sess != nil {
		if sess.drainingConn == ac {
			sess.drainingConn, t, sess.drainingTimer = nil, sess.drainingTimer, nil
		}
		if sess.conn == ac {
			sess.conn, sess.detachedAt = nil, time.Now()
		}
	}
	h.mu.Unlock()
	if t != nil {
		t.Stop()
	}
}

func (h *Hub) isCurrentConn(sess *Session, ac *activeConn) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !sess.closed && sess.conn == ac
}

func (h *Hub) removeSessionLocked(sess *Session) *activeConn {
	if sess.drainingTimer != nil {
		sess.drainingTimer.Stop()
		sess.drainingTimer = nil
	}
	drain := sess.drainingConn
	sess.drainingConn, sess.closed, sess.conn = nil, true, nil
	if sess.meter != nil {
		close(sess.meter)
		sess.meter = nil
	}
	delete(h.sessions, sess.sessionID)
	delete(h.pendingPermissions, sess.sessionID)
	prefix := sess.sessionID + ":"
	for _, node := range h.nodes {
		for k := range node.replicatedTracks {
			if strings.HasPrefix(k, prefix) {
				delete(node.replicatedTracks, k)
			}
		}
	}
	pinsChanged := false
	if idx := slices.Index(h.pins, sess.participantID); idx >= 0 {
		h.pins, pinsChanged = slices.Delete(h.pins, idx, idx+1), true
	}
	h.version++
	h.broadcastDeltaLocked(h.version, nil, []uint32{sess.participantID}, pinsChanged, sess.sessionID)
	h.reconcileOtherInboundLocked(sess.sessionID)
	return drain
}

func (h *Hub) filterTracksLocked(sess *Session, tracks []*piccolopb.Track) (accepted []*piccolopb.Track, remoteMutes []*piccolopb.RemoteMute) {
	for _, tr := range tracks {
		if tr == nil || tr.TrackId == 0 {
			continue
		}
		if isAudioTrack(tr) && !sess.canPublishAudio {
			remoteMutes = append(remoteMutes, &piccolopb.RemoteMute{TrackId: tr.TrackId, Reason: piccolopb.TrackUnpublishReason_TRACK_UNPUBLISH_REASON_PERMISSION_REVOKED})
			continue
		}
		cp := proto.Clone(tr).(*piccolopb.Track)
		if isAudioTrack(tr) {
			sess.selfMuted = tr.Muted
			cp.Muted = tr.Muted || sess.muted
		}
		accepted = append(accepted, cp)
	}
	return accepted, remoteMutes
}

func (h *Hub) reconcileInboundLocked(sub *Session) (snapshot, delta *piccolopb.InboundTracks) {
	type key struct{ pid, tid uint32 }
	type binding struct {
		ssrc, rtx uint32
		paused    bool
	}
	desired := make(map[key]binding)
	add := func(pub *Session, tr *piccolopb.Track) {
		ssrc, rtx := trackSSRC(pub, tr)
		desired[key{pub.participantID, tr.TrackId}] = binding{ssrc, rtx, tr.Paused}
	}
	for _, pub := range h.sessions {
		if !pub.closed && pub.sessionID != sub.sessionID {
			for _, tr := range pub.tracks {
				if tr != nil && tr.TrackId != 0 && isAudioTrack(tr) {
					add(pub, tr)
				}
			}
		}
	}
	for _, req := range sub.explicitSubs {
		if req == nil {
			continue
		}
		pub := h.sessions[req.SessionId]
		if pub == nil && req.SessionId == "" && req.ParticipantId != 0 {
			for _, c := range h.sessions {
				if !c.closed && c.participantID == req.ParticipantId {
					pub = c
					break
				}
			}
		}
		if pub == nil || pub.closed || pub.sessionID == sub.sessionID {
			continue
		}
		var match *piccolopb.Track
		for _, tr := range pub.tracks {
			if tr != nil && ((req.TrackId != 0 && tr.TrackId == req.TrackId) || (match == nil && req.TrackType != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED && tr.TrackType == req.TrackType)) {
				match = tr
				if tr.TrackId == req.TrackId {
					break
				}
			}
		}
		if match != nil {
			add(pub, match)
		}
	}

	existing := make(map[key]*piccolopb.InboundTrack, len(sub.inbound))
	var removed []uint32
	var upserted []*piccolopb.InboundTrack
	for rid, it := range sub.inbound {
		k := key{it.ParticipantId, it.TrackId}
		if _, ok := desired[k]; !ok {
			removed = append(removed, rid)
			delete(sub.inbound, rid)
		} else {
			existing[k] = it
		}
	}
	for k, b := range desired {
		if it := existing[k]; it != nil {
			if it.Ssrc != b.ssrc || it.RtxSsrc != b.rtx || it.Paused != b.paused {
				it.Ssrc, it.RtxSsrc, it.Paused = b.ssrc, b.rtx, b.paused
				upserted = append(upserted, proto.Clone(it).(*piccolopb.InboundTrack))
			}
			continue
		}
		sub.nextReceiverID++
		it := &piccolopb.InboundTrack{ReceiverId: sub.nextReceiverID, ParticipantId: k.pid, TrackId: k.tid, Paused: b.paused, Ssrc: b.ssrc, RtxSsrc: b.rtx}
		sub.inbound[it.ReceiverId] = it
		upserted = append(upserted, proto.Clone(it).(*piccolopb.InboundTrack))
	}
	all := make([]*piccolopb.InboundTrack, 0, len(sub.inbound))
	for _, it := range sub.inbound {
		all = append(all, proto.Clone(it).(*piccolopb.InboundTrack))
	}
	slices.SortFunc(all, func(a, b *piccolopb.InboundTrack) int { return cmp.Compare(a.ReceiverId, b.ReceiverId) })
	if len(upserted) > 0 || len(removed) > 0 {
		slices.Sort(removed)
		delta = &piccolopb.InboundTracks{Tracks: upserted, RemovedReceiverIds: removed}
	}
	return &piccolopb.InboundTracks{IsSnapshot: true, Tracks: all}, delta
}

func (h *Hub) reconcileOtherInboundLocked(exclude string) {
	for _, s := range h.sessions {
		if !s.closed && s.sessionID != exclude && s.conn != nil {
			if _, delta := h.reconcileInboundLocked(s); delta != nil {
				s.conn.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{InboundTracks: delta})
			}
		}
	}
}

func (h *Hub) buildParticipantProtoLocked(s *Session) *piccolopb.Participant {
	tracks := make([]*piccolopb.Track, len(s.tracks))
	for i, tr := range s.tracks {
		tracks[i] = proto.Clone(tr).(*piccolopb.Track)
	}
	return &piccolopb.Participant{
		ParticipantId: s.participantID, Backstage: s.backstage, UserId: s.userID, SessionId: s.sessionID,
		Tracks:   &piccolopb.TrackList{Tracks: tracks},
		Metadata: &piccolopb.ParticipantMetadata{Name: s.name, Roles: slices.Clone(s.roles), Custom: slices.Clone(s.custom), JoinedAtOffsetSeconds: s.joinedAtOffset},
	}
}

func (h *Hub) buildCallStateChunksLocked(epoch, version uint32) []*piccolopb.CallState {
	parts := make([]*piccolopb.Participant, 0, len(h.sessions))
	for _, s := range h.sessions {
		if !s.closed {
			parts = append(parts, h.buildParticipantProtoLocked(s))
		}
	}
	slices.SortFunc(parts, func(a, b *piccolopb.Participant) int { return cmp.Compare(a.ParticipantId, b.ParticipantId) })
	count := &piccolopb.ParticipantCount{Total: uint32(len(parts))}
	pins := &piccolopb.PinList{ParticipantIds: slices.Clone(h.pins)}

	full := &piccolopb.CallState{
		Epoch: epoch, Version: version, IsSnapshot: true,
		ParticipantCount: count, Pins: pins, Participants: parts,
	}
	if piccolo.TypedFrameSize(full) <= piccolo.MaxMessageBytes {
		return []*piccolopb.CallState{full}
	}

	var chunks []*piccolopb.CallState
	var cur *piccolopb.CallState
	newChunk := func(idx uint32) *piccolopb.CallState {
		cs := &piccolopb.CallState{
			Epoch: epoch, Version: version, IsSnapshot: true,
			ChunkIndex: idx, MoreChunks: true,
		}
		if idx == 0 {
			cs.ParticipantCount = count
			cs.Pins = pins
		}
		return cs
	}
	for _, p := range parts {
		if cur == nil {
			cur = newChunk(uint32(len(chunks)))
		}
		cur.Participants = append(cur.Participants, p)
		if piccolo.TypedFrameSize(cur) > piccolo.MaxMessageBytes && len(cur.Participants) > 1 {
			cur.Participants = cur.Participants[:len(cur.Participants)-1]
			chunks = append(chunks, cur)
			cur = newChunk(uint32(len(chunks)))
			cur.Participants = append(cur.Participants, p)
		}
	}
	if cur != nil {
		cur.MoreChunks = false
		chunks = append(chunks, cur)
	}
	if len(chunks) == 0 {
		full.Participants = nil
		return []*piccolopb.CallState{full}
	}
	return chunks
}

func (h *Hub) sendCallStateSnapshotLocked(ac *activeConn, epoch, version uint32) bool {
	chunks := h.buildCallStateChunksLocked(epoch, version)
	frames := make([][]byte, 0, len(chunks))
	for _, chunk := range chunks {
		raw, err := piccolo.MarshalTypedFrame(piccolo.FrameCallState, chunk)
		if err != nil {
			slog.Warn("marshal call state snapshot failed", "epoch", epoch, "version", version, "chunk", chunk.ChunkIndex, "err", err)
			return false
		}
		frames = append(frames, raw)
	}
	if !ac.enqueue(frames...) {
		slog.Warn("enqueue call state snapshot failed", "epoch", epoch, "version", version, "chunks", len(frames))
		return false
	}
	return true
}

func (h *Hub) broadcastDeltaLocked(version uint32, updated []*Session, removedIDs []uint32, includePins bool, exclude string) {
	var total uint32
	for _, s := range h.sessions {
		if !s.closed {
			total++
		}
	}
	parts := make([]*piccolopb.Participant, len(updated))
	for i, s := range updated {
		parts[i] = h.buildParticipantProtoLocked(s)
	}
	var pinList *piccolopb.PinList
	if includePins {
		pinList = &piccolopb.PinList{ParticipantIds: slices.Clone(h.pins)}
	}
	for _, s := range h.sessions {
		if !s.closed && s.conn != nil && s.sessionID != exclude {
			s.conn.sendEvent(piccolo.FrameCallState, &piccolopb.CallState{
				Epoch: s.conn.node.epoch, Version: version, ParticipantCount: &piccolopb.ParticipantCount{Total: total},
				Pins: pinList, RemovedParticipantIds: slices.Clone(removedIDs), Participants: parts,
			})
		}
	}
}

func (h *Hub) broadcastReliableEventLocked(name string, data []byte, exclude string) {
	for _, s := range h.sessions {
		if !s.closed && s.conn != nil && s.sessionID != exclude {
			s.conn.sendReliableCustomEvent(name, data)
		}
	}
}

func (h *Hub) sendMigrateToNode(sessionID, targetNodeID, transport, leaseID string, abortOnErr bool) (string, error) {
	h.mu.Lock()
	node, sess, coord := h.nodes[targetNodeID], h.sessions[sessionID], h.coordinator
	if node == nil || sess == nil || sess.closed || sess.conn == nil {
		h.mu.Unlock()
		if abortOnErr && coord != nil && leaseID != "" {
			coord.AbortMigration(leaseID)
		}
		return "", fmt.Errorf("session %q or target %q unavailable", sessionID, targetNodeID)
	}
	eff := transport
	if eff == "" || eff == "auto" {
		eff = sess.transport
	}
	targetURL := node.Addr()
	if eff == "wss" {
		targetURL = node.WSSURL()
	}
	conn, tok := sess.conn, h.issueResumeToken(sessionID)
	sess.resumeToken = tok
	h.mu.Unlock()

	h.migrateHintMu.RLock()
	hint := h.migrateHint
	h.migrateHintMu.RUnlock()
	if hint != nil {
		hint(sessionID, eff)
	}
	if !conn.sendEvent(piccolo.FrameMigrate, &piccolopb.Migrate{Url: targetURL, ResumeToken: tok, DeadlineMs: 10000, Reason: piccolopb.GoAwayReason_GO_AWAY_REASON_REBALANCE}) {
		if abortOnErr && coord != nil && leaseID != "" {
			coord.AbortMigration(leaseID)
		}
		return "", errors.New("failed to enqueue migrate event")
	}
	return targetURL, nil
}

func validTransport(t string) (string, error) {
	t = cmp.Or(t, "auto")
	if t != "auto" && t != "quic" && t != "tcp" && t != "wss" {
		return "", fmt.Errorf("invalid transport %q", t)
	}
	return t, nil
}

func (h *Hub) MigrateSession(sessionID, targetNodeID, transport string) (string, error) {
	transport, err := validTransport(transport)
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	sess := h.sessions[sessionID]
	if sess == nil || sess.closed || sess.conn == nil {
		h.mu.Unlock()
		return "", fmt.Errorf("session %q not attached", sessionID)
	}
	src, coord, rep := sess.nodeID, h.coordinator, h.replicator
	h.mu.Unlock()
	plan, err := coord.PlanMigration(context.Background(), h, []string{sessionID}, src, targetNodeID)
	if err != nil {
		return "", err
	}
	chosen := plan.Assignments[sessionID]
	if rep != nil {
		if err := rep.PrewarmNode(context.Background(), h, chosen); err != nil {
			coord.AbortMigration(plan.LeaseID)
			return "", err
		}
	}
	return h.sendMigrateToNode(sessionID, chosen, transport, plan.LeaseID, true)
}

func (h *Hub) DrainNode(nodeID, transport string) (map[string]string, error) {
	transport, err := validTransport(transport)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	if h.nodes[nodeID] == nil {
		h.mu.Unlock()
		return nil, fmt.Errorf("unknown node %q", nodeID)
	}
	var subs, pubs []string
	for _, s := range h.sessions {
		if s.closed || s.conn == nil || s.nodeID != nodeID {
			continue
		}
		if len(s.tracks) > 0 {
			pubs = append(pubs, s.sessionID)
		} else {
			subs = append(subs, s.sessionID)
		}
	}
	ordered, coord, rep := append(subs, pubs...), h.coordinator, h.replicator
	h.mu.Unlock()
	if len(ordered) == 0 {
		return map[string]string{}, nil
	}
	plan, err := coord.PlanMigration(context.Background(), h, ordered, nodeID, "auto")
	if err != nil {
		return nil, err
	}
	warmed := make(map[string]bool)
	for _, tgt := range plan.Assignments {
		if warmed[tgt] {
			continue
		}
		if rep != nil {
			if err := rep.PrewarmNode(context.Background(), h, tgt); err != nil {
				coord.AbortMigration(plan.LeaseID)
				return nil, err
			}
		}
		warmed[tgt] = true
	}
	for i, sid := range ordered {
		if _, err := h.sendMigrateToNode(sid, plan.Assignments[sid], transport, plan.LeaseID, false); err != nil {
			if coord != nil {
				if i == 0 {
					coord.AbortMigration(plan.LeaseID)
				} else {
					coord.AbortMigration(plan.LeaseID, ordered[i:]...)
				}
			}
			return plan.Assignments, err
		}
	}
	return plan.Assignments, nil
}

func (h *Hub) DropSession(sessionID string) error {
	h.mu.Lock()
	sess := h.sessions[sessionID]
	if sess == nil || sess.closed || sess.conn == nil {
		h.mu.Unlock()
		return fmt.Errorf("session %q not attached", sessionID)
	}
	conn, drain := sess.conn, sess.drainingConn
	h.mu.Unlock()
	if drain != nil && drain != conn {
		drain.closeNow()
	}
	conn.closeNow()
	slog.Info("drop", "session", sessionID)
	return nil
}

func (h *Hub) ModerateSession(sessionID, action string) error {
	h.mu.Lock()
	sess := h.sessions[sessionID]
	if sess == nil || sess.closed {
		h.mu.Unlock()
		return fmt.Errorf("session %q not found", sessionID)
	}
	switch action {
	case "mute", "unmute":
		muted := action == "mute"
		sess.muted = muted
		if muted {
			sess.audioLevel.Store(0)
		}
		var mutes []*piccolopb.RemoteMute
		for _, tr := range sess.tracks {
			if tr != nil && isAudioTrack(tr) {
				tr.Muted = muted || sess.selfMuted
				if muted {
					mutes = append(mutes, &piccolopb.RemoteMute{TrackId: tr.TrackId, Reason: piccolopb.TrackUnpublishReason_TRACK_UNPUBLISH_REASON_MODERATION})
				}
			}
		}
		h.version++
		if sess.conn != nil {
			sess.conn.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{
				PublishOptions: &piccolopb.PublishOptionList{PublishOptions: []*piccolopb.PublishOption{{TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Paused: muted || sess.selfMuted}}},
				RemoteMutes:    mutes,
			})
		}
		h.broadcastDeltaLocked(h.version, []*Session{sess}, nil, false, "")
		h.mu.Unlock()
		h.wakeTelemetry()
		return nil
	case "pin", "unpin":
		idx := slices.Index(h.pins, sess.participantID)
		if (action == "pin" && idx < 0) || (action == "unpin" && idx >= 0) {
			if action == "pin" {
				h.pins = append(h.pins, sess.participantID)
			} else {
				h.pins = slices.Delete(h.pins, idx, idx+1)
			}
			h.version++
			h.broadcastDeltaLocked(h.version, nil, nil, true, "")
		}
		h.mu.Unlock()
		return nil
	case "backstage_on", "backstage_off":
		if bs := action == "backstage_on"; sess.backstage != bs {
			sess.backstage = bs
			h.version++
			h.broadcastDeltaLocked(h.version, []*Session{sess}, nil, false, "")
		}
		h.mu.Unlock()
		return nil
	case "kick":
		conn := sess.conn
		drain := h.removeSessionLocked(sess)
		h.mu.Unlock()
		if drain != nil && drain != conn {
			go drain.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_KICKED)
		}
		if conn != nil {
			conn.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_KICKED)
		}
		return nil
	default:
		h.mu.Unlock()
		return fmt.Errorf("unknown moderation action %q", action)
	}
}

func (h *Hub) HandlePermission(sessionID, action string) error {
	if action != "approve" && action != "deny" {
		return fmt.Errorf("invalid permission action %q", action)
	}
	h.mu.Lock()
	sess := h.sessions[sessionID]
	if sess == nil || sess.closed {
		h.mu.Unlock()
		return fmt.Errorf("session %q not found", sessionID)
	}
	delete(h.pendingPermissions, sessionID)
	evName := "permission.denied"
	if action == "approve" {
		sess.canPublishAudio, evName = true, "permission.granted"
		if sess.conn != nil {
			sess.conn.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{Grants: &piccolopb.CallGrants{CanPublishAudio: true}})
		}
	}
	b, _ := json.Marshal(map[string]any{"session_id": sess.sessionID, "participant_id": sess.participantID, "user_id": sess.userID, "name": sess.name, "can_publish_audio": sess.canPublishAudio})
	h.broadcastReliableEventLocked(evName, b, "")
	h.mu.Unlock()
	return nil
}

func (h *Hub) SetQualityOverride(level string) error {
	switch level {
	case "", "excellent", "good", "fair", "poor":
	default:
		return fmt.Errorf("invalid quality level %q", level)
	}
	h.mu.Lock()
	h.qualityOverride = level
	h.mu.Unlock()
	h.wakeTelemetry()
	return nil
}

func (h *Hub) signResume(body string) []byte {
	mac := hmac.New(sha256.New, h.resumeKey[:])
	mac.Write([]byte(body))
	return mac.Sum(nil)
}

func (h *Hub) issueResumeToken(sessionID string) []byte {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	body := fmt.Sprintf("%s|%d|%x", sessionID, time.Now().Add(resumeTokenLifetime).Unix(), nonce)
	return []byte(body + "|" + hex.EncodeToString(h.signResume(body)))
}

func (h *Hub) verifyResumeToken(tok []byte) (string, bool) {
	p := strings.Split(string(tok), "|")
	if len(p) != 4 {
		return "", false
	}
	sig, err := hex.DecodeString(p[3])
	exp, err2 := strconv.ParseInt(p[1], 10, 64)
	if err != nil || err2 != nil || time.Now().Unix() > exp || !hmac.Equal(sig, h.signResume(p[0]+"|"+p[1]+"|"+p[2])) {
		return "", false
	}
	return p[0], true
}

func parseJoinIdentity(token []byte) (userID, name string, roles []string, custom []byte) {
	var c struct {
		UserID string          `json:"user_id"`
		Sub    string          `json:"sub"`
		Name   string          `json:"name"`
		Roles  []string        `json:"roles"`
		Role   string          `json:"role"`
		Custom json.RawMessage `json:"custom"`
	}
	unpack := func() (string, string, []string, []byte) {
		r := c.Roles
		if len(r) == 0 && c.Role != "" {
			r = []string{c.Role}
		}
		return cmp.Or(c.UserID, c.Sub), c.Name, r, c.Custom
	}
	raw := strings.TrimSpace(string(token))
	if strings.HasPrefix(raw, "{") && json.Unmarshal([]byte(raw), &c) == nil {
		return unpack()
	}
	if p := strings.Split(raw, "."); len(p) == 3 {
		if d, err := base64.RawURLEncoding.DecodeString(p[1]); err == nil && json.Unmarshal(d, &c) == nil && (c.UserID != "" || c.Sub != "") {
			return unpack()
		}
	}
	if raw != "" && utf8.ValidString(raw) && len(raw) <= 64 {
		return raw, "", nil, nil
	}
	return "", "", nil, nil
}

func sanitizeID(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	return cmp.Or(b.String(), "user")
}

func cloneSubs(subs []*piccolopb.TrackSubscription) []*piccolopb.TrackSubscription {
	var out []*piccolopb.TrackSubscription
	for _, s := range subs {
		if s != nil {
			out = append(out, proto.Clone(s).(*piccolopb.TrackSubscription))
		}
	}
	return out
}

func tracksEqual(a, b []*piccolopb.Track) bool {
	return slices.EqualFunc(a, b, func(x, y *piccolopb.Track) bool { return proto.Equal(x, y) })
}
