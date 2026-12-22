package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/GetStream/getstream-go-webrtc/piccolo"
	"github.com/GetStream/getstream-go-webrtc/quicmedia"
	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/thesyncim/gopus"
	"google.golang.org/protobuf/proto"
)

const (
	defaultCallCID       = "default:piccolo-showcase"
	resumeTTLSeconds     = 300
	telemetryInterval    = 250 * time.Millisecond
	writeQueueCap        = 128
	speakingHoldDuration = 600 * time.Millisecond
	audioSampleRate      = 48000
	audioChannels        = 1
	audioFrameSamples    = 960 // 20 ms at 48 kHz
)

// Hub coordinates shared call state, media forwarding, migrations, moderation,
// permissions, custom events, and call.telemetry ticks across sfu-a and sfu-b.
type Hub struct {
	callCID       string
	startedAtUnix uint32
	ca            *devCA
	resumeKey     [32]byte

	mu                 sync.Mutex
	nodes              map[string]*SFUNode
	nodeOrder          []string
	version            uint32
	nextParticipantID  uint32
	nextSessionSeq     uint64
	nextConnID         uint64
	telemetrySeq       uint32
	pins               []uint32
	qualityOverride    string
	sessions           map[string]*Session
	pendingPermissions map[string]*PendingPermission

	// Optional hook invoked when POST /migrate targets the in-process Aria peer
	// so Aria's connector honors explicit quic/tcp/wss selection on migration.
	migrateHintMu sync.RWMutex
	migrateHint   func(sessionID, transport string)

	telemetryWake chan struct{}
	stopCh        chan struct{}
	wg            sync.WaitGroup
	once          sync.Once
}

// SFUNode is one micro-SFU endpoint (sfu-a or sfu-b) backed by the shared Hub.
type SFUNode struct {
	id    string
	epoch uint32
	hub   *Hub
	ln    *nodeListener
}

func (n *SFUNode) ID() string   { return n.id }
func (n *SFUNode) Addr() string { return n.ln.Addr() }
func (n *SFUNode) WSSURL() string {
	return "wss://" + n.ln.Addr() + wsSignalPath
}

// PendingPermission represents a client's active permission.request.
type PendingPermission struct {
	SessionID     string `json:"session_id"`
	ParticipantID uint32 `json:"participant_id"`
	UserID        string `json:"user_id"`
	Name          string `json:"name"`
	Reason        string `json:"reason"`
	RequestedAt   string `json:"requested_at"`
}

// QST1TrackSnapshot is the JSON representation of one TrackRxStats entry.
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

// QST1Snapshot is the JSON representation of the last QST1 report received.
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

// Session holds the durable state for one participant across reconnects/migrations.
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
	muted           bool
	canPublishAudio bool
	tracks          []*piccolopb.Track
	explicitSubs    []*piccolopb.TrackSubscription
	inbound         map[uint32]*piccolopb.InboundTrack
	nextReceiverID  uint32
	lastQST1        *QST1Snapshot
	resumeToken     []byte
	conn            *activeConn
	detachedAt      time.Time // last time conn became nil; drives resume-TTL reaping
	closed          bool

	// Audio energy metering updated lock-free from OnRTP via meterMu.
	meterMu     sync.Mutex
	opusDec     *gopus.Decoder
	pcmBuf      []float32
	audioLevel  atomic.Uint32
	lastAudioNs atomic.Int64
}

// marshalTypedFrame encodes [frameType][proto3 bytes], enforcing the 64 KiB
// single-frame limit every client reader applies.
func marshalTypedFrame(frameType byte, msg proto.Message) ([]byte, error) {
	body, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	if 1+len(body) > piccolo.MaxMessageBytes {
		return nil, fmt.Errorf("frame 0x%02x exceeds %d bytes", frameType, piccolo.MaxMessageBytes)
	}
	raw := make([]byte, 1+len(body))
	raw[0] = frameType
	copy(raw[1:], body)
	return raw, nil
}

type activeConn struct {
	id          uint64
	node        *SFUNode
	transport   string
	fc          piccolo.ReliableConn
	mc          *quicmedia.Conn
	qc          *quic.Conn
	batchMu     sync.Mutex
	closed      bool // guarded by batchMu; set before writeCh is closed
	writeCh     chan []byte
	uniTxSem    chan struct{} // bounds concurrent outbound uni-stream writers
	customMsgID atomic.Uint32
	doneCh      chan struct{}
	readDone    chan struct{}
	closeOnce   sync.Once
}

func newActiveConn(id uint64, node *SFUNode, transport string, fc piccolo.ReliableConn, mc *quicmedia.Conn, qc *quic.Conn) *activeConn {
	c := &activeConn{
		id:        id,
		node:      node,
		transport: transport,
		fc:        fc,
		mc:        mc,
		qc:        qc,
		writeCh:   make(chan []byte, writeQueueCap),
		uniTxSem:  make(chan struct{}, piccolo.MaxIncomingUniStreams),
		doneCh:    make(chan struct{}),
		readDone:  make(chan struct{}),
	}
	go c.writeLoop()
	return c
}

func (c *activeConn) writeLoop() {
	defer close(c.doneCh)
	for frame := range c.writeCh {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := c.fc.WriteFrame(ctx, frame)
		cancel()
		if err != nil {
			_ = c.fc.Close()
			return
		}
	}
}

func (c *activeConn) enqueue(frame []byte) bool {
	if len(frame) == 0 {
		return false
	}
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	if c.closed {
		return false
	}
	select {
	case <-c.doneCh:
		return false
	default:
	}
	cp := make([]byte, len(frame))
	copy(cp, frame)
	select {
	case c.writeCh <- cp:
		return true
	default:
		c.failSlowPeerLocked()
		return false
	}
}

// failSlowPeerLocked tears the link down when a reliable frame cannot be queued.
// Silently dropping it would leave the peer's call state permanently diverged;
// a closed link makes the client resume and receive a fresh snapshot.
func (c *activeConn) failSlowPeerLocked() {
	go c.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED)
}

// closeWriteQueue marks the conn closed and closes writeCh exactly once, under
// batchMu so no enqueue can race a send onto the closed channel.
func (c *activeConn) closeWriteQueue(final []byte) (sent bool) {
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	if final != nil {
		select {
		case c.writeCh <- final:
			sent = true
		default:
		}
	}
	c.closed = true
	close(c.writeCh)
	return sent
}

func (c *activeConn) enqueueBatch(frames [][]byte) bool {
	if len(frames) == 0 || len(frames) > cap(c.writeCh) {
		return false
	}
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	if c.closed {
		return false
	}
	select {
	case <-c.doneCh:
		return false
	default:
	}
	if cap(c.writeCh)-len(c.writeCh) < len(frames) {
		return false
	}
	for _, f := range frames {
		c.writeCh <- f
	}
	return true
}

func (c *activeConn) sendEvent(frameType byte, msg proto.Message) bool {
	raw, err := marshalTypedFrame(frameType, msg)
	if err != nil {
		return false
	}
	return c.enqueue(raw)
}

func (c *activeConn) sendReliableCustomEvent(name string, data []byte) bool {
	raw, err := piccolo.EncodeCustomEventInto(nil, piccolo.FrameServerEvent, name, data)
	if err != nil {
		return false
	}
	if len(data) <= piccolo.MaxCustomEventSingleData {
		return c.enqueue(raw)
	}
	if c.qc != nil {
		select {
		case <-c.doneCh:
			return false
		default:
		}
		select {
		case c.uniTxSem <- struct{}{}:
		default:
			return false
		}
		go func() {
			defer func() { <-c.uniTxSem }()
			ctx, cancel := context.WithTimeout(c.qc.Context(), piccolo.UniStreamReadTimeout)
			defer cancel()
			_ = piccolo.WriteUniFrame(ctx, c.qc, raw)
		}()
		return true
	}
	frags, err := piccolo.SplitWireFragments(raw, piccolo.MaxTunnelFragmentPayload, func() uint32 {
		return c.customMsgID.Add(1)
	})
	if err != nil {
		return false
	}
	return c.enqueueBatch(frags)
}

func (c *activeConn) sendCloseAndShutdown(code piccolopb.CloseCode) {
	c.closeOnce.Do(func() {
		if c.mc != nil {
			c.mc.SetSink(nil, 0)
			c.mc.Stop()
		}
		var final []byte
		if code != piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED {
			final, _ = marshalTypedFrame(piccolo.FrameServerClose, &piccolopb.Close{Code: code})
		}
		sentClose := c.closeWriteQueue(final)
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-c.doneCh:
			timer.Stop()
		case <-timer.C:
		}
		// Give the peer a brief window to read Close(code) and close its link
		// before CancelWrite / CONNECTION_CLOSE aborts unacked QUIC stream data.
		if sentClose {
			readTimer := time.NewTimer(250 * time.Millisecond)
			select {
			case <-c.readDone:
				readTimer.Stop()
			case <-readTimer.C:
			}
		}
		_ = c.fc.Close()
	})
}

func (c *activeConn) closeNow() {
	c.closeOnce.Do(func() {
		if c.mc != nil {
			c.mc.SetSink(nil, 0)
			c.mc.Stop()
		}
		c.closeWriteQueue(nil)
		_ = c.fc.Close()
		<-c.doneCh
	})
}

// NewHub creates the shared call hub and starts sfu-a and sfu-b listeners.
func NewHub(callCID, addrA, addrB string, ca *devCA) (*Hub, error) {
	if callCID == "" {
		callCID = defaultCallCID
	}
	h := &Hub{
		callCID:            callCID,
		startedAtUnix:      uint32(time.Now().Unix()),
		ca:                 ca,
		nodes:              make(map[string]*SFUNode, 2),
		sessions:           make(map[string]*Session),
		pendingPermissions: make(map[string]*PendingPermission),
		telemetryWake:      make(chan struct{}, 1),
		stopCh:             make(chan struct{}),
	}
	if _, err := rand.Read(h.resumeKey[:]); err != nil {
		return nil, fmt.Errorf("generate resume key: %w", err)
	}

	nodeSpecs := []struct {
		id    string
		epoch uint32
		addr  string
	}{
		{id: "sfu-a", epoch: 1, addr: addrA},
		{id: "sfu-b", epoch: 2, addr: addrB},
	}
	for _, spec := range nodeSpecs {
		node := &SFUNode{
			id:    spec.id,
			epoch: spec.epoch,
			hub:   h,
		}
		ln, err := startNodeListener(node, spec.addr, ca)
		if err != nil {
			h.Close()
			return nil, err
		}
		node.ln = ln
		h.nodes[spec.id] = node
		h.nodeOrder = append(h.nodeOrder, spec.id)
	}

	h.wg.Add(1)
	go h.telemetryLoop()
	return h, nil
}

func (h *Hub) Node(id string) *SFUNode {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.nodes[id]
}

func (h *Hub) SetMigrateHint(fn func(sessionID, transport string)) {
	h.migrateHintMu.Lock()
	h.migrateHint = fn
	h.migrateHintMu.Unlock()
}

func (h *Hub) Close() {
	h.once.Do(func() {
		close(h.stopCh)
		h.wg.Wait()

		h.mu.Lock()
		conns := make([]*activeConn, 0, len(h.sessions))
		for _, s := range h.sessions {
			if s.conn != nil {
				conns = append(conns, s.conn)
				s.conn = nil
			}
		}
		nodes := make([]*SFUNode, 0, len(h.nodes))
		for _, id := range h.nodeOrder {
			if n := h.nodes[id]; n != nil {
				nodes = append(nodes, n)
			}
		}
		h.mu.Unlock()

		for _, c := range conns {
			c.closeNow()
		}
		for _, n := range nodes {
			if n.ln != nil {
				n.ln.Close()
			}
		}
	})
}

func (n *SFUNode) serveConn(ctx context.Context, fc piccolo.ReliableConn, mc *quicmedia.Conn, qc *quic.Conn, transport string) {
	h := n.hub
	h.mu.Lock()
	h.nextConnID++
	connID := h.nextConnID
	h.mu.Unlock()

	ac := newActiveConn(connID, n, transport, fc, mc, qc)
	defer ac.closeNow()
	defer close(ac.readDone)

	// Wait for the initial Attach frame.
	attachCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	rxBuf := make([]byte, 0, 4096)
	raw, err := fc.ReadFrame(attachCtx, rxBuf)
	cancel()
	if err != nil {
		return
	}
	if len(raw) == 0 || raw[0] != piccolo.FrameAttach {
		ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
		return
	}
	att := &piccolopb.Attach{}
	if err := proto.Unmarshal(raw[1:], att); err != nil {
		ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
		return
	}

	sess, closeCode := h.handleAttach(n, ac, att)
	if closeCode != piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED {
		ac.sendCloseAndShutdown(closeCode)
		return
	}
	// Every exit path below must unbind the conn so broadcasts stop targeting it.
	defer h.detachConn(sess, ac)

	uniCtx, uniCancel := context.WithCancel(ctx)
	var uniWG sync.WaitGroup
	defer func() {
		uniCancel()
		uniWG.Wait()
	}()
	if qc != nil {
		uniWG.Add(1)
		go func() {
			defer uniWG.Done()
			h.acceptUniStreams(uniCtx, sess, ac, qc)
		}()
	}

	assembler := piccolo.NewWireFragmentAssembler(piccolo.MaxUniStreamMessageBytes, piccolo.FrameClientEvent)
	defer assembler.Reset()

	for {
		b, err := fc.ReadFrame(ctx, rxBuf[:0])
		if err != nil {
			return
		}
		rxBuf = b
		if len(b) == 0 {
			ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
			return
		}
		switch b[0] {
		case piccolo.FramePublish:
			pub := &piccolopb.Publish{}
			if proto.Unmarshal(b[1:], pub) == nil {
				h.handlePublish(sess, ac, pub)
			}
		case piccolo.FrameSubscribe:
			sub := &piccolopb.Subscribe{}
			if proto.Unmarshal(b[1:], sub) == nil {
				h.handleSubscribe(sess, ac, sub)
			}
		case piccolo.FrameClientEvent:
			if len(b[1:]) > 1+piccolo.MaxCustomEventName+piccolo.MaxCustomEventSingleData {
				ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
				return
			}
			ce, cErr := piccolo.DecodeCustomEvent(b[1:], true)
			if cErr != nil || len(ce.Data) > piccolo.MaxCustomEventSingleData {
				ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
				return
			}
			if h.isCurrentConn(sess, ac) {
				h.handleCustomEvent(sess, ce, true)
			}
		case piccolo.FrameFragment:
			if qc != nil {
				// 0x30 is TCP/WSS only; QUIC carries large events on uni-streams.
				ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
				return
			}
			full, fErr := assembler.Push(b[1:])
			if fErr != nil {
				ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
				return
			}
			if len(full) == 0 {
				continue
			}
			if full[0] != piccolo.FrameClientEvent {
				ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
				return
			}
			ce, cErr := piccolo.DecodeCustomEvent(full[1:], true)
			if cErr != nil {
				ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
				return
			}
			if h.isCurrentConn(sess, ac) {
				h.handleCustomEvent(sess, ce, true)
			}
		case piccolo.FrameClientClose:
			cl := &piccolopb.Close{}
			_ = proto.Unmarshal(b[1:], cl)
			if cl.GetCode() == piccolopb.CloseCode_CLOSE_CODE_LEAVE {
				h.handleLeave(sess, ac)
			}
			return
		default:
			ac.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_INVALID)
			return
		}
	}
}

func (h *Hub) acceptUniStreams(ctx context.Context, sess *Session, ac *activeConn, qc *quic.Conn) {
	sem := make(chan struct{}, piccolo.MaxIncomingUniStreams)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		st, err := qc.AcceptUniStream(ctx)
		if err != nil {
			return
		}
		// The peer regains stream credit at FIN, before the handler below returns, so a
		// compliant burst can briefly exceed the limit; wait for a slot instead of dropping.
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			st.CancelRead(0)
			return
		}
		wg.Add(1)
		go func(rs *quic.ReceiveStream) {
			defer wg.Done()
			defer func() { <-sem }()
			raw, rErr := piccolo.ReadUniFrame(ctx, rs, piccolo.MaxUniStreamMessageBytes)
			if rErr != nil || len(raw) == 0 || raw[0] != piccolo.FrameClientEvent {
				return
			}
			ce, cErr := piccolo.DecodeCustomEvent(raw[1:], true)
			if cErr != nil {
				return
			}
			if h.isCurrentConn(sess, ac) {
				h.handleCustomEvent(sess, ce, true)
			}
		}(st)
	}
}

func (h *Hub) handleAttach(node *SFUNode, ac *activeConn, att *piccolopb.Attach) (*Session, piccolopb.CloseCode) {
	if att.Generation == 0 {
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

func (h *Hub) handleJoin(node *SFUNode, ac *activeConn, att *piccolopb.Attach, join *piccolopb.Join) (*Session, piccolopb.CloseCode) {
	if join == nil {
		return nil, piccolopb.CloseCode_CLOSE_CODE_INVALID
	}
	userID, displayName, roles, custom := parseJoinIdentity(join.Token)

	h.mu.Lock()
	h.nextSessionSeq++
	if userID == "" {
		userID = fmt.Sprintf("guest-%d", h.nextSessionSeq)
	}
	if displayName == "" {
		if userID == "aria" {
			displayName = "Aria (Go SDK)"
		} else {
			displayName = userID
		}
	}
	if len(roles) == 0 {
		if userID == "aria" {
			roles = []string{"host"}
		} else {
			roles = []string{"participant"}
		}
	}
	sid := join.UnifiedSessionId
	if sid == "" || h.sessions[sid] != nil {
		sid = fmt.Sprintf("sess-%s-%d", sanitizeID(userID), h.nextSessionSeq)
	}
	h.nextParticipantID++
	pid := h.nextParticipantID

	nowUnix := uint32(time.Now().Unix())
	joinedOffset := uint32(0)
	if nowUnix > h.startedAtUnix {
		joinedOffset = nowUnix - h.startedAtUnix
	}

	sess := &Session{
		sessionID:       sid,
		participantID:   pid,
		userID:          userID,
		name:            displayName,
		roles:           roles,
		custom:          custom,
		joinedAtOffset:  joinedOffset,
		nodeID:          node.id,
		transport:       ac.transport,
		generation:      att.Generation,
		canPublishAudio: userID == "aria",
		inbound:         make(map[uint32]*piccolopb.InboundTrack),
		conn:            ac,
	}
	sess.resumeToken = h.issueResumeToken(sid)

	accepted, remoteMutes := h.filterTracksLocked(sess, att.GetActiveTracks().GetTracks())
	sess.tracks = accepted

	if att.Subscribe != nil {
		sess.explicitSubs = cloneTrackSubscriptions(att.Subscribe.Subscriptions)
	}
	h.sessions[sid] = sess
	h.version++
	ver := h.version

	// Build authoritative InboundTracks snapshot for the joining session.
	inboundSnap, _ := h.reconcileInboundLocked(sess)
	if ac.mc != nil {
		ac.mc.SetSink(&sessionMediaSink{hub: h, sess: sess, connID: ac.id}, att.Generation)
	}

	attUpdate := &piccolopb.SessionUpdate{
		Grants: &piccolopb.CallGrants{
			CanPublishAudio: sess.canPublishAudio,
		},
		RemoteMutes:      remoteMutes,
		InboundTracks:    inboundSnap,
		ResumeToken:      append([]byte(nil), sess.resumeToken...),
		ResumeTtlSeconds: resumeTTLSeconds,
	}
	attEv := &piccolopb.Attached{
		SessionId:         sess.sessionID,
		ResumeToken:       append([]byte(nil), sess.resumeToken...),
		ResumeTtlSeconds:  resumeTTLSeconds,
		SelfParticipantId: sess.participantID,
		Epoch:             node.epoch,
		StartedAtUnix:     h.startedAtUnix,
		SessionUpdate:     attUpdate,
	}
	snapEv := h.buildCallStateSnapshotLocked(node.epoch, ver)

	// Enqueue Attached then CallState snapshot before releasing h.mu so FIFO order is guaranteed.
	ac.sendEvent(piccolo.FrameAttached, attEv)
	ac.sendEvent(piccolo.FrameCallState, snapEv)

	// Notify existing peers of the new participant and any newly published audio tracks.
	h.broadcastDeltaLocked(ver, []*Session{sess}, nil, false, sess.sessionID)
	if len(sess.tracks) > 0 {
		h.reconcileOtherInboundLocked(sess.sessionID)
	}
	h.mu.Unlock()

	h.wakeTelemetry()
	slog.Info("join", "node", node.id, "transport", ac.transport, "session", sess.sessionID, "user", sess.userID, "pid", sess.participantID, "gen", att.Generation)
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

	oldConn := sess.conn
	sess.conn = ac
	sess.nodeID = node.id
	sess.transport = ac.transport
	sess.generation = att.Generation
	sess.resumeToken = h.issueResumeToken(sid)

	tracksChanged := false
	var remoteMutes []*piccolopb.RemoteMute
	if att.ActiveTracks != nil {
		accepted, rm := h.filterTracksLocked(sess, att.ActiveTracks.Tracks)
		remoteMutes = rm
		if !tracksEqual(sess.tracks, accepted) {
			sess.tracks = accepted
			tracksChanged = true
		}
	}
	if att.Subscribe != nil {
		sess.explicitSubs = cloneTrackSubscriptions(att.Subscribe.Subscriptions)
	}

	if tracksChanged {
		h.version++
	}
	ver := h.version

	inboundSnap, _ := h.reconcileInboundLocked(sess)
	if ac.mc != nil {
		ac.mc.SetSink(&sessionMediaSink{hub: h, sess: sess, connID: ac.id}, att.Generation)
	}

	var pubOpts *piccolopb.PublishOptionList
	if sess.muted {
		pubOpts = &piccolopb.PublishOptionList{
			PublishOptions: []*piccolopb.PublishOption{{
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Paused:    true,
			}},
		}
	}

	attUpdate := &piccolopb.SessionUpdate{
		Grants: &piccolopb.CallGrants{
			CanPublishAudio: sess.canPublishAudio,
		},
		PublishOptions:   pubOpts,
		RemoteMutes:      remoteMutes,
		InboundTracks:    inboundSnap,
		ResumeToken:      append([]byte(nil), sess.resumeToken...),
		ResumeTtlSeconds: resumeTTLSeconds,
	}
	attEv := &piccolopb.Attached{
		SessionId:         sess.sessionID,
		ResumeToken:       append([]byte(nil), sess.resumeToken...),
		ResumeTtlSeconds:  resumeTTLSeconds,
		SelfParticipantId: sess.participantID,
		Epoch:             node.epoch,
		StartedAtUnix:     h.startedAtUnix,
		SessionUpdate:     attUpdate,
	}
	ac.sendEvent(piccolo.FrameAttached, attEv)

	// Send full CallState snapshot whenever epoch changed, cursor is (0,0), or version differs.
	if res.Epoch == 0 || res.Epoch != node.epoch || res.StateVersion != ver {
		ac.sendEvent(piccolo.FrameCallState, h.buildCallStateSnapshotLocked(node.epoch, ver))
	}

	if tracksChanged {
		h.broadcastDeltaLocked(ver, []*Session{sess}, nil, false, sess.sessionID)
		h.reconcileOtherInboundLocked(sess.sessionID)
	}
	h.mu.Unlock()

	if oldConn != nil && oldConn != ac {
		go oldConn.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	}
	h.wakeTelemetry()
	slog.Info("resume", "node", node.id, "transport", ac.transport, "session", sess.sessionID, "user", sess.userID, "gen", att.Generation)
	return sess, piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED
}

func (h *Hub) handlePublish(sess *Session, ac *activeConn, pub *piccolopb.Publish) {
	h.mu.Lock()
	if sess.closed || sess.conn != ac {
		h.mu.Unlock()
		return
	}
	accepted, remoteMutes := h.filterTracksLocked(sess, pub.Tracks)
	changed := !tracksEqual(sess.tracks, accepted)
	sess.tracks = accepted

	if len(remoteMutes) > 0 || changed {
		var pubOpts *piccolopb.PublishOptionList
		if sess.muted {
			pubOpts = &piccolopb.PublishOptionList{
				PublishOptions: []*piccolopb.PublishOption{{
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
					Paused:    true,
				}},
			}
		}
		ac.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{
			PublishOptions: pubOpts,
			RemoteMutes:    remoteMutes,
		})
	}
	if changed {
		h.version++
		ver := h.version
		h.broadcastDeltaLocked(ver, []*Session{sess}, nil, false, "")
		h.reconcileOtherInboundLocked(sess.sessionID)
	}
	h.mu.Unlock()
}

func (h *Hub) handleSubscribe(sess *Session, ac *activeConn, sub *piccolopb.Subscribe) {
	h.mu.Lock()
	if sess.closed || sess.conn != ac {
		h.mu.Unlock()
		return
	}
	sess.explicitSubs = cloneTrackSubscriptions(sub.Subscriptions)
	snap, _ := h.reconcileInboundLocked(sess)
	ac.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{
		InboundTracks: snap,
	})
	h.mu.Unlock()
}

func (h *Hub) handleCustomEvent(sender *Session, ev piccolo.CustomEvent, reliable bool) {
	if piccolo.ValidateCustomEvent(ev.Name, ev.Data, reliable) != nil {
		return
	}

	if reliable && ev.Name == "permission.request" {
		reason := "Requesting microphone access"
		var payload struct {
			Reason string `json:"reason"`
		}
		if len(ev.Data) > 0 && json.Unmarshal(ev.Data, &payload) == nil && strings.TrimSpace(payload.Reason) != "" {
			reason = strings.TrimSpace(payload.Reason)
		}

		h.mu.Lock()
		if sender.closed {
			h.mu.Unlock()
			return
		}
		req := &PendingPermission{
			SessionID:     sender.sessionID,
			ParticipantID: sender.participantID,
			UserID:        sender.userID,
			Name:          sender.name,
			Reason:        reason,
			RequestedAt:   time.Now().UTC().Format(time.RFC3339),
		}
		h.pendingPermissions[sender.sessionID] = req
		outData, _ := json.Marshal(req)
		h.broadcastReliableEventLocked("permission.requested", outData, "")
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
	targets := make([]*activeConn, 0, len(h.sessions))
	for _, s := range h.sessions {
		if s.closed || s.sessionID == sender.sessionID || s.conn == nil {
			continue
		}
		targets = append(targets, s.conn)
	}
	h.mu.Unlock()

	for _, c := range targets {
		if c.mc != nil {
			_ = c.mc.SendEphemeral(raw)
		}
	}
}

func (h *Hub) handleLeave(sess *Session, ac *activeConn) {
	h.mu.Lock()
	if sess.closed || sess.conn != ac {
		h.mu.Unlock()
		return
	}
	h.removeSessionLocked(sess)
	h.mu.Unlock()
	slog.Info("leave", "session", sess.sessionID, "user", sess.userID)
}

func (h *Hub) detachConn(sess *Session, ac *activeConn) {
	h.mu.Lock()
	if sess != nil && sess.conn == ac {
		sess.conn = nil
		sess.detachedAt = time.Now()
	}
	h.mu.Unlock()
}

// isCurrentConn reports whether ac is still the live link of an open session.
func (h *Hub) isCurrentConn(sess *Session, ac *activeConn) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !sess.closed && sess.conn == ac
}

func (h *Hub) removeSessionLocked(sess *Session) {
	sess.closed = true
	sess.conn = nil
	delete(h.sessions, sess.sessionID)
	delete(h.pendingPermissions, sess.sessionID)

	pinsChanged := false
	if idx := slices.Index(h.pins, sess.participantID); idx >= 0 {
		h.pins = slices.Delete(h.pins, idx, idx+1)
		pinsChanged = true
	}

	h.version++
	ver := h.version
	h.broadcastDeltaLocked(ver, nil, []uint32{sess.participantID}, pinsChanged, sess.sessionID)
	h.reconcileOtherInboundLocked(sess.sessionID)
}

func (h *Hub) filterTracksLocked(sess *Session, tracks []*piccolopb.Track) (accepted []*piccolopb.Track, remoteMutes []*piccolopb.RemoteMute) {
	for _, tr := range tracks {
		if tr == nil || tr.TrackId == 0 {
			continue
		}
		isAudio := tr.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO || tr.TrackType == piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE_AUDIO
		if isAudio && !sess.canPublishAudio {
			remoteMutes = append(remoteMutes, &piccolopb.RemoteMute{
				TrackId: tr.TrackId,
				Reason:  piccolopb.TrackUnpublishReason_TRACK_UNPUBLISH_REASON_PERMISSION_REVOKED,
			})
			continue
		}
		cp := proto.Clone(tr).(*piccolopb.Track)
		if isAudio && sess.muted {
			cp.Muted = true
		}
		accepted = append(accepted, cp)
	}
	return accepted, remoteMutes
}

func (h *Hub) reconcileInboundLocked(sub *Session) (snapshot *piccolopb.InboundTracks, delta *piccolopb.InboundTracks) {
	type trackKey struct {
		pid uint32
		tid uint32
	}
	type trackBinding struct {
		ssrc    uint32
		rtxSSRC uint32
		paused  bool
	}
	desired := make(map[trackKey]trackBinding)

	// 1. Auto-subscribe audio tracks from all other active sessions.
	for _, pub := range h.sessions {
		if pub.closed || pub.sessionID == sub.sessionID {
			continue
		}
		for _, tr := range pub.tracks {
			if tr == nil || tr.TrackId == 0 {
				continue
			}
			if tr.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO || tr.TrackType == piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE_AUDIO {
				var ssrc, rtx uint32
				if len(tr.Layers) > 0 && tr.Layers[0] != nil {
					ssrc = tr.Layers[0].Ssrc
					rtx = tr.Layers[0].RtxSsrc
				}
				if ssrc == 0 {
					ssrc = (pub.participantID << 16) | (tr.TrackId & 0xffff)
				}
				desired[trackKey{pid: pub.participantID, tid: tr.TrackId}] = trackBinding{
					ssrc:    ssrc,
					rtxSSRC: rtx,
					paused:  tr.Paused,
				}
			}
		}
	}

	// 2. Reconcile explicit subscriptions (video/screenshare or explicit audio).
	for _, req := range sub.explicitSubs {
		if req == nil {
			continue
		}
		var pub *Session
		if req.SessionId != "" {
			pub = h.sessions[req.SessionId]
		} else if req.ParticipantId != 0 {
			for _, candidate := range h.sessions {
				if !candidate.closed && candidate.participantID == req.ParticipantId {
					pub = candidate
					break
				}
			}
		}
		if pub == nil || pub.closed || pub.sessionID == sub.sessionID {
			continue
		}
		var matched *piccolopb.Track
		if req.TrackId != 0 {
			for _, tr := range pub.tracks {
				if tr != nil && tr.TrackId == req.TrackId {
					matched = tr
					break
				}
			}
		}
		if matched == nil && req.TrackType != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED {
			for _, tr := range pub.tracks {
				if tr != nil && tr.TrackType == req.TrackType {
					matched = tr
					break
				}
			}
		}
		if matched == nil {
			continue
		}
		var ssrc, rtx uint32
		if len(matched.Layers) > 0 && matched.Layers[0] != nil {
			ssrc = matched.Layers[0].Ssrc
			rtx = matched.Layers[0].RtxSsrc
		}
		if ssrc == 0 {
			ssrc = (pub.participantID << 16) | (matched.TrackId & 0xffff)
		}
		desired[trackKey{pid: pub.participantID, tid: matched.TrackId}] = trackBinding{
			ssrc:    ssrc,
			rtxSSRC: rtx,
			paused:  matched.Paused,
		}
	}

	existingByKey := make(map[trackKey]*piccolopb.InboundTrack, len(sub.inbound))
	var removedIDs []uint32
	for rid, it := range sub.inbound {
		key := trackKey{pid: it.ParticipantId, tid: it.TrackId}
		if _, ok := desired[key]; !ok {
			removedIDs = append(removedIDs, rid)
			delete(sub.inbound, rid)
			continue
		}
		existingByKey[key] = it
	}

	var upserted []*piccolopb.InboundTrack
	for key, bind := range desired {
		if existing, ok := existingByKey[key]; ok {
			if existing.Ssrc != bind.ssrc || existing.RtxSsrc != bind.rtxSSRC || existing.Paused != bind.paused {
				existing.Ssrc = bind.ssrc
				existing.RtxSsrc = bind.rtxSSRC
				existing.Paused = bind.paused
				upserted = append(upserted, proto.Clone(existing).(*piccolopb.InboundTrack))
			}
			continue
		}
		sub.nextReceiverID++
		it := &piccolopb.InboundTrack{
			ReceiverId:    sub.nextReceiverID,
			ParticipantId: key.pid,
			TrackId:       key.tid,
			Paused:        bind.paused,
			Ssrc:          bind.ssrc,
			RtxSsrc:       bind.rtxSSRC,
		}
		sub.inbound[it.ReceiverId] = it
		upserted = append(upserted, proto.Clone(it).(*piccolopb.InboundTrack))
	}

	allTracks := make([]*piccolopb.InboundTrack, 0, len(sub.inbound))
	for _, it := range sub.inbound {
		allTracks = append(allTracks, proto.Clone(it).(*piccolopb.InboundTrack))
	}
	slices.SortFunc(allTracks, func(a, b *piccolopb.InboundTrack) int {
		if a.ReceiverId < b.ReceiverId {
			return -1
		}
		if a.ReceiverId > b.ReceiverId {
			return 1
		}
		return 0
	})
	snapshot = &piccolopb.InboundTracks{
		IsSnapshot: true,
		Tracks:     allTracks,
	}

	if len(upserted) > 0 || len(removedIDs) > 0 {
		slices.Sort(removedIDs)
		delta = &piccolopb.InboundTracks{
			IsSnapshot:         false,
			Tracks:             upserted,
			RemovedReceiverIds: removedIDs,
		}
	}
	return snapshot, delta
}

func (h *Hub) reconcileOtherInboundLocked(excludeSessionID string) {
	for _, s := range h.sessions {
		if s.closed || s.sessionID == excludeSessionID || s.conn == nil {
			continue
		}
		_, delta := h.reconcileInboundLocked(s)
		if delta != nil {
			s.conn.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{
				InboundTracks: delta,
			})
		}
	}
}

func (h *Hub) buildParticipantProtoLocked(s *Session) *piccolopb.Participant {
	tracks := make([]*piccolopb.Track, 0, len(s.tracks))
	for _, tr := range s.tracks {
		tracks = append(tracks, proto.Clone(tr).(*piccolopb.Track))
	}
	return &piccolopb.Participant{
		ParticipantId: s.participantID,
		Backstage:     s.backstage,
		UserId:        s.userID,
		SessionId:     s.sessionID,
		Tracks:        &piccolopb.TrackList{Tracks: tracks},
		Metadata: &piccolopb.ParticipantMetadata{
			Name:                  s.name,
			Roles:                 append([]string(nil), s.roles...),
			Custom:                append([]byte(nil), s.custom...),
			JoinedAtOffsetSeconds: s.joinedAtOffset,
		},
	}
}

func (h *Hub) buildCallStateSnapshotLocked(epoch, version uint32) *piccolopb.CallState {
	participants := make([]*piccolopb.Participant, 0, len(h.sessions))
	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		participants = append(participants, h.buildParticipantProtoLocked(s))
	}
	slices.SortFunc(participants, func(a, b *piccolopb.Participant) int {
		if a.ParticipantId < b.ParticipantId {
			return -1
		}
		if a.ParticipantId > b.ParticipantId {
			return 1
		}
		return 0
	})
	return &piccolopb.CallState{
		Epoch:      epoch,
		Version:    version,
		IsSnapshot: true,
		ChunkIndex: 0,
		MoreChunks: false,
		ParticipantCount: &piccolopb.ParticipantCount{
			Total: uint32(len(participants)),
		},
		Pins:         &piccolopb.PinList{ParticipantIds: append([]uint32(nil), h.pins...)},
		Participants: participants,
	}
}

func (h *Hub) broadcastDeltaLocked(version uint32, updated []*Session, removedIDs []uint32, includePins bool, excludeSessionID string) {
	total := uint32(0)
	for _, s := range h.sessions {
		if !s.closed {
			total++
		}
	}
	parts := make([]*piccolopb.Participant, 0, len(updated))
	for _, s := range updated {
		parts = append(parts, h.buildParticipantProtoLocked(s))
	}
	var pinList *piccolopb.PinList
	if includePins {
		pinList = &piccolopb.PinList{ParticipantIds: append([]uint32(nil), h.pins...)}
	}

	for _, s := range h.sessions {
		if s.closed || s.conn == nil || s.sessionID == excludeSessionID {
			continue
		}
		s.conn.sendEvent(piccolo.FrameCallState, &piccolopb.CallState{
			Epoch:      s.conn.node.epoch,
			Version:    version,
			IsSnapshot: false,
			ChunkIndex: 0,
			MoreChunks: false,
			ParticipantCount: &piccolopb.ParticipantCount{
				Total: total,
			},
			Pins:                  pinList,
			RemovedParticipantIds: append([]uint32(nil), removedIDs...),
			Participants:          parts,
		})
	}
}

func (h *Hub) broadcastReliableEventLocked(name string, data []byte, excludeSessionID string) {
	for _, s := range h.sessions {
		if s.closed || s.conn == nil || s.sessionID == excludeSessionID {
			continue
		}
		s.conn.sendReliableCustomEvent(name, data)
	}
}

// sessionMediaSink implements quicmedia.Sink and quicmedia.EphemeralSink.
type sessionMediaSink struct {
	hub    *Hub
	sess   *Session
	connID uint64
}

func (s *sessionMediaSink) OnRTP(pkt []byte) {
	if len(pkt) <= quicmedia.MinRTP {
		return
	}
	srcSSRC := binary.BigEndian.Uint32(pkt[8:12])
	pt := pkt[1] & 0x7f
	payload, ok := quicmedia.RTPPayload(pkt)
	if !ok {
		return
	}

	type forwardTarget struct {
		mc      *quicmedia.Conn
		dstSSRC uint32
	}

	h := s.hub
	h.mu.Lock()
	if s.sess.closed || s.sess.conn == nil || s.sess.conn.id != s.connID || s.sess.muted {
		h.mu.Unlock()
		s.sess.audioLevel.Store(0)
		return
	}

	// Match publisher track ID by SSRC (or fall back to first audio track).
	var trackID uint32
	isOpus := pt == quicmedia.DefaultPayloadType || pt == 111
	for _, tr := range s.sess.tracks {
		if tr == nil {
			continue
		}
		for _, l := range tr.Layers {
			if l != nil && l.Ssrc == srcSSRC {
				trackID = tr.TrackId
				for _, enc := range tr.Encodings {
					if enc != nil && enc.Codec == piccolopb.CodecId_CODEC_ID_OPUS && uint8(enc.PayloadType) == pt {
						isOpus = true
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
				break
			}
		}
	}
	pubPID := s.sess.participantID

	var targets []forwardTarget
	if trackID != 0 {
		for _, peer := range h.sessions {
			if peer.closed || peer.sessionID == s.sess.sessionID || peer.conn == nil || peer.conn.mc == nil {
				continue
			}
			for _, it := range peer.inbound {
				if it.ParticipantId == pubPID && it.TrackId == trackID && !it.Paused {
					targets = append(targets, forwardTarget{
						mc:      peer.conn.mc,
						dstSSRC: it.Ssrc,
					})
					break
				}
			}
		}
	}
	h.mu.Unlock()

	// Update real RMS audio level via pure-Go gopus decoder outside hub.mu.
	if isOpus {
		s.sess.updateOpusLevel(payload)
	}

	var scratch [quicmedia.MaxRTPDatagram]byte
	for _, t := range targets {
		if t.dstSSRC != 0 && t.dstSSRC != srcSSRC && len(pkt) <= len(scratch) {
			copy(scratch[:len(pkt)], pkt)
			binary.BigEndian.PutUint32(scratch[8:12], t.dstSSRC)
			t.mc.SendRTP(scratch[:len(pkt)])
		} else {
			t.mc.SendRTP(pkt)
		}
	}
}

func (s *sessionMediaSink) OnRTCP(_ []rtcp.Packet) {}

func (s *sessionMediaSink) OnStats(snap quicmedia.StatsSnapshot) {
	tracks := make([]QST1TrackSnapshot, 0, len(snap.Report.Tracks))
	for _, tr := range snap.Report.Tracks {
		tracks = append(tracks, QST1TrackSnapshot{
			TrackID:          tr.TrackID,
			SourceEpoch:      tr.SourceEpoch,
			PlayedMs:         tr.PlayedMs,
			ConcealedMs:      tr.ConcealedMs,
			Underruns:        tr.Underruns,
			BufferMs:         tr.BufferMs,
			PacketsLost:      tr.PacketsLost,
			PacketsRecovered: tr.PacketsRecovered,
		})
	}
	qst := &QST1Snapshot{
		Seq:           snap.Report.Seq,
		Final:         snap.Report.Final,
		RTTMs:         math.Round(float64(snap.RTT.Microseconds())/10.0) / 100.0,
		AttachmentGen: snap.AttachmentGen,
		MaxGlitchMs:   snap.Report.MaxGlitchMs,
		UplinkDrops:   snap.Report.UplinkDrops,
		Tracks:        tracks,
		ReceivedAt:    time.Now().UTC().Format(time.RFC3339),
	}
	h := s.hub
	h.mu.Lock()
	if !s.sess.closed && s.sess.conn != nil && s.sess.conn.id == s.connID {
		s.sess.lastQST1 = qst
	}
	h.mu.Unlock()
}

func (s *sessionMediaSink) OnEphemeral(frame []byte) {
	ce, err := piccolo.DecodeCustomEvent(frame, false)
	if err != nil {
		return
	}
	s.hub.mu.Lock()
	active := !s.sess.closed && s.sess.conn != nil && s.sess.conn.id == s.connID
	s.hub.mu.Unlock()
	if !active {
		return
	}
	s.hub.handleCustomEvent(s.sess, ce, false)
}

func (s *Session) updateOpusLevel(opusPayload []byte) {
	s.meterMu.Lock()
	defer s.meterMu.Unlock()

	if s.opusDec == nil {
		dec, err := gopus.NewDecoder(gopus.DefaultDecoderConfig(audioSampleRate, audioChannels))
		if err != nil {
			return
		}
		s.opusDec = dec
		s.pcmBuf = make([]float32, 5760) // up to 120ms mono
	}
	n, err := s.opusDec.Decode(opusPayload, s.pcmBuf)
	if err != nil || n <= 0 {
		return
	}
	var sumSq float64
	for i := range n {
		v := float64(s.pcmBuf[i])
		sumSq += v * v
	}
	rms := math.Sqrt(sumSq / float64(n))
	level := rmsToLevel5Bit(rms)
	s.audioLevel.Store(uint32(level))
	s.lastAudioNs.Store(time.Now().UnixNano())
}

func rmsToLevel5Bit(rms float64) uint8 {
	if rms <= 1e-4 {
		return 0
	}
	db := 20.0 * math.Log10(rms) // -80..0 dBFS
	if db <= -60.0 {
		return 0
	}
	if db >= 0.0 {
		return 31
	}
	lvl := int(math.Round(((db + 60.0) / 60.0) * 31.0))
	if lvl < 0 {
		return 0
	}
	if lvl > 31 {
		return 31
	}
	return uint8(lvl)
}

func (h *Hub) wakeTelemetry() {
	select {
	case h.telemetryWake <- struct{}{}:
	default:
	}
}

func (h *Hub) telemetryLoop() {
	defer h.wg.Done()
	ticker := time.NewTicker(telemetryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case <-ticker.C:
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
	case "excellent":
		return 3
	default:
		return 3
	}
}

func (h *Hub) emitTelemetryTick() {
	now := time.Now()
	h.mu.Lock()
	// A resume token is only valid for resumeTTLSeconds; past that the session can never return.
	for _, s := range h.sessions {
		if s.conn == nil && !s.detachedAt.IsZero() && now.Sub(s.detachedAt) > resumeTTLSeconds*time.Second {
			h.removeSessionLocked(s)
		}
	}
	if len(h.sessions) == 0 {
		h.mu.Unlock()
		return
	}
	h.telemetrySeq++
	if h.telemetrySeq == 0 {
		h.telemetrySeq = 1
	}
	seq := h.telemetrySeq
	connQ := qualityTo2Bit(h.qualityOverride)

	type telemetryParticipant struct {
		ParticipantID uint32 `json:"participant_id"`
		ConnQuality   uint8  `json:"conn_quality"`
		IsSpeaking    bool   `json:"is_speaking"`
		AudioLevel    uint8  `json:"audio_level"`
	}
	telemetryParts := make([]telemetryParticipant, 0, len(h.sessions))
	var domID uint32
	var domLevel uint8
	deliveries := make([]*activeConn, 0, len(h.sessions))

	for _, s := range h.sessions {
		if s.closed {
			continue
		}
		level, speaking := s.currentAudioState(now)
		if speaking && level > domLevel {
			domLevel = level
			domID = s.participantID
		}
		telemetryParts = append(telemetryParts, telemetryParticipant{
			ParticipantID: s.participantID,
			ConnQuality:   connQ,
			IsSpeaking:    speaking,
			AudioLevel:    level,
		})
		if s.conn != nil {
			deliveries = append(deliveries, s.conn)
		}
	}
	h.mu.Unlock()

	if len(deliveries) == 0 {
		return
	}
	teleJSON, err := json.Marshal(map[string]any{
		"seq":                 seq,
		"dominant_speaker_id": domID,
		"participants":        telemetryParts,
	})
	if err != nil || len(teleJSON) > piccolo.MaxUnreliableCustomEventData {
		return
	}
	telemetryRaw, err := piccolo.EncodeCustomEventPayloadInto(nil, "call.telemetry", teleJSON, false)
	if err != nil {
		return
	}

	for _, conn := range deliveries {
		if conn.mc != nil {
			_ = conn.mc.SendEphemeral(telemetryRaw)
		}
	}
}

func (s *Session) currentAudioState(now time.Time) (level uint8, speaking bool) {
	if s.muted {
		return 0, false
	}
	lastNs := s.lastAudioNs.Load()
	if lastNs == 0 || now.Sub(time.Unix(0, lastNs)) > speakingHoldDuration {
		return 0, false
	}
	lvl := uint8(s.audioLevel.Load() & 0x1f)
	return lvl, lvl >= 4
}

// Control operations called by control.go.

func (h *Hub) MigrateSession(sessionID, targetNodeID, transport string) (string, error) {
	if transport == "" {
		transport = "quic"
	}
	switch transport {
	case "quic", "tcp", "wss":
	default:
		return "", fmt.Errorf("invalid transport %q", transport)
	}

	h.mu.Lock()
	node := h.nodes[targetNodeID]
	if node == nil {
		h.mu.Unlock()
		return "", fmt.Errorf("unknown target node %q", targetNodeID)
	}
	sess := h.sessions[sessionID]
	if sess == nil || sess.closed || sess.conn == nil {
		h.mu.Unlock()
		return "", fmt.Errorf("session %q not attached", sessionID)
	}
	targetURL := node.Addr()
	if transport == "wss" {
		targetURL = node.WSSURL()
	}
	freshTok := h.issueResumeToken(sess.sessionID)
	sess.resumeToken = freshTok
	conn := sess.conn
	h.mu.Unlock()

	h.migrateHintMu.RLock()
	hint := h.migrateHint
	h.migrateHintMu.RUnlock()
	if hint != nil {
		hint(sessionID, transport)
	}

	ok := conn.sendEvent(piccolo.FrameMigrate, &piccolopb.Migrate{
		Url:         targetURL,
		ResumeToken: freshTok,
		DeadlineMs:  10000,
		Reason:      piccolopb.GoAwayReason_GO_AWAY_REASON_REBALANCE,
	})
	if !ok {
		return "", errors.New("failed to enqueue migrate event")
	}
	return targetURL, nil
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
		var remoteMutes []*piccolopb.RemoteMute
		for _, tr := range sess.tracks {
			if tr != nil && (tr.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO || tr.TrackType == piccolopb.TrackType_TRACK_TYPE_SCREEN_SHARE_AUDIO) {
				tr.Muted = muted
				if muted {
					remoteMutes = append(remoteMutes, &piccolopb.RemoteMute{
						TrackId: tr.TrackId,
						Reason:  piccolopb.TrackUnpublishReason_TRACK_UNPUBLISH_REASON_MODERATION,
					})
				}
			}
		}
		h.version++
		ver := h.version
		if sess.conn != nil {
			sess.conn.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{
				PublishOptions: &piccolopb.PublishOptionList{
					PublishOptions: []*piccolopb.PublishOption{{
						TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
						Paused:    muted,
					}},
				},
				RemoteMutes: remoteMutes,
			})
		}
		h.broadcastDeltaLocked(ver, []*Session{sess}, nil, false, "")
		h.mu.Unlock()
		h.wakeTelemetry()
		return nil

	case "pin", "unpin":
		idx := slices.Index(h.pins, sess.participantID)
		changed := false
		if action == "pin" && idx < 0 {
			h.pins = append(h.pins, sess.participantID)
			changed = true
		} else if action == "unpin" && idx >= 0 {
			h.pins = slices.Delete(h.pins, idx, idx+1)
			changed = true
		}
		if changed {
			h.version++
			h.broadcastDeltaLocked(h.version, nil, nil, true, "")
		}
		h.mu.Unlock()
		return nil

	case "backstage_on", "backstage_off":
		bs := action == "backstage_on"
		if sess.backstage != bs {
			sess.backstage = bs
			h.version++
			h.broadcastDeltaLocked(h.version, []*Session{sess}, nil, false, "")
		}
		h.mu.Unlock()
		return nil

	case "kick":
		conn := sess.conn
		h.removeSessionLocked(sess)
		h.mu.Unlock()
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
		sess.canPublishAudio = true
		evName = "permission.granted"
		if sess.conn != nil {
			sess.conn.sendEvent(piccolo.FrameSessionUpdate, &piccolopb.SessionUpdate{
				Grants: &piccolopb.CallGrants{
					CanPublishAudio: true,
				},
			})
		}
	}

	payload, _ := json.Marshal(map[string]any{
		"session_id":        sess.sessionID,
		"participant_id":    sess.participantID,
		"user_id":           sess.userID,
		"name":              sess.name,
		"can_publish_audio": sess.canPublishAudio,
	})
	h.broadcastReliableEventLocked(evName, payload, "")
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

// Resume token signing & verification.

func (h *Hub) issueResumeToken(sessionID string) []byte {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	exp := time.Now().Add(resumeTTLSeconds * time.Second).Unix()
	body := fmt.Sprintf("%s|%d|%x", sessionID, exp, nonce)
	mac := hmac.New(sha256.New, h.resumeKey[:])
	mac.Write([]byte(body))
	sig := hex.EncodeToString(mac.Sum(nil))
	return []byte(body + "|" + sig)
}

func (h *Hub) verifyResumeToken(tok []byte) (string, bool) {
	parts := strings.Split(string(tok), "|")
	if len(parts) != 4 {
		return "", false
	}
	body := parts[0] + "|" + parts[1] + "|" + parts[2]
	gotSig, err := hex.DecodeString(parts[3])
	if err != nil {
		return "", false
	}
	mac := hmac.New(sha256.New, h.resumeKey[:])
	mac.Write([]byte(body))
	if !hmac.Equal(gotSig, mac.Sum(nil)) {
		return "", false
	}
	exp, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || time.Now().Unix() > exp {
		return "", false
	}
	return parts[0], true
}

// Identity extraction helper supporting plain user ID, JSON, or JWT tokens.
func parseJoinIdentity(token []byte) (userID, name string, roles []string, custom []byte) {
	raw := strings.TrimSpace(string(token))
	if raw == "" {
		return "", "", nil, nil
	}
	if strings.HasPrefix(raw, "{") {
		var obj struct {
			UserID string          `json:"user_id"`
			Sub    string          `json:"sub"`
			Name   string          `json:"name"`
			Roles  []string        `json:"roles"`
			Role   string          `json:"role"`
			Custom json.RawMessage `json:"custom"`
		}
		if json.Unmarshal([]byte(raw), &obj) == nil {
			userID = obj.UserID
			if userID == "" {
				userID = obj.Sub
			}
			name = obj.Name
			roles = obj.Roles
			if len(roles) == 0 && obj.Role != "" {
				roles = []string{obj.Role}
			}
			if len(obj.Custom) > 0 {
				custom = obj.Custom
			}
			return userID, name, roles, custom
		}
	}
	// Check JWT (header.payload.signature).
	if parts := strings.Split(raw, "."); len(parts) == 3 {
		if decoded, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			var claims struct {
				UserID string   `json:"user_id"`
				Sub    string   `json:"sub"`
				Name   string   `json:"name"`
				Roles  []string `json:"roles"`
				Role   string   `json:"role"`
			}
			if json.Unmarshal(decoded, &claims) == nil && (claims.UserID != "" || claims.Sub != "") {
				userID = claims.UserID
				if userID == "" {
					userID = claims.Sub
				}
				name = claims.Name
				roles = claims.Roles
				if len(roles) == 0 && claims.Role != "" {
					roles = []string{claims.Role}
				}
				return userID, name, roles, nil
			}
		}
	}
	if utf8.ValidString(raw) && len(raw) <= 64 {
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
	if b.Len() == 0 {
		return "user"
	}
	return b.String()
}

func cloneTrackSubscriptions(subs []*piccolopb.TrackSubscription) []*piccolopb.TrackSubscription {
	if len(subs) == 0 {
		return nil
	}
	out := make([]*piccolopb.TrackSubscription, 0, len(subs))
	for _, s := range subs {
		if s != nil {
			out = append(out, proto.Clone(s).(*piccolopb.TrackSubscription))
		}
	}
	return out
}

func tracksEqual(a, b []*piccolopb.Track) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}
