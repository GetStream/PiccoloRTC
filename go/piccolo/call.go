package piccolo

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/pion/rtcp"
	"google.golang.org/protobuf/proto"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

const (
	defaultAudioTrackID      uint32 = 1
	defaultAudioClockRate    uint32 = 48000
	defaultAudioChannels     uint32 = 1
	defaultOpusFrameSamples  uint32 = 960
	defaultCallStatsInterval        = time.Second
	maxDedupEntries                 = 256
)

// CallAudioConfig configures optional outbound Opus audio publishing on Call.
type CallAudioConfig struct {
	Publish              bool
	TrackID              uint32 // default 1
	SSRC                 uint32 // random non-zero via crypto/rand if 0
	RTXSSRC              uint32 // random non-zero != SSRC via crypto/rand if 0 and !DisableRTX
	PayloadType          uint8  // default quicmedia.DefaultPayloadType (111)
	RTXPayloadType       uint8  // default quicmedia.RTXPayloadType (112) when !DisableRTX
	REDPayloadType       uint8  // default quicmedia.REDPayloadType (63) when !DisableRED
	DisableRED           bool
	DisableRTX           bool
	ClockRate            uint32 // default 48000
	Channels             uint32 // default 1
	DisableDTX           bool
	AudioLevelExtID      uint8             // default DefaultAudioLevelExtID (1) when !DisableAudioLevelExt
	DisableAudioLevelExt bool              // disables RFC 6464 header extension extraction
	AudioLevelDecoder    AudioLevelDecoder // optional PCM decoder used when RFC 6464 ext is absent
}

// CallConfig configures the high-level Piccolo Call wrapper.
type CallConfig struct {
	URL              string
	CallCID          string
	Tokens           TokenProvider
	Connector        Connector
	AllowMigrate     func(string) bool
	IncludeMetadata  bool // explicit opt-in; zero value is false
	Codecs           []piccolopb.CodecId
	UnifiedSessionID string
	ClientDetails    *piccolopb.ClientDetails
	Audio            CallAudioConfig
	// StatsInterval sets the periodic QST1 report interval.
	// Zero defaults to 1s; negative disables periodic reports.
	StatsInterval    time.Duration
	HandoverOverlap  time.Duration
	ReconnectBackoff time.Duration
	MaxBackoff       time.Duration
	MaxRetries       int
}

// InboundAudioPacket is a parsed, routed, deduplicated inbound RTP audio packet.
type InboundAudioPacket struct {
	Route       ResolvedMediaRoute
	Participant *ParticipantView
	SSRC        uint32
	Seq         uint16
	Timestamp   uint32
	PayloadType uint8
	Marker      bool
	Payload     []byte
	Raw         []byte
}

// ConnectionQuality summarizes observed connection health.
type ConnectionQuality uint8

const (
	QualityUnknown ConnectionQuality = iota
	QualityExcellent
	QualityGood
	QualityFair
	QualityPoor
)

// String returns a human-readable quality label.
func (q ConnectionQuality) String() string {
	switch q {
	case QualityExcellent:
		return "excellent"
	case QualityGood:
		return "good"
	case QualityFair:
		return "fair"
	case QualityPoor:
		return "poor"
	default:
		return "unknown"
	}
}

// CallStats holds a snapshot of Call lifecycle and inbound audio counters.
type CallStats struct {
	State             ClientState
	Generation        uint32
	RxPackets         uint64
	DuplicatesDropped uint64
	Quality           ConnectionQuality
}

// AudioState is a snapshot of local audio publishing and mute state.
type AudioState struct {
	CanPublish        bool
	Muted             bool
	OutputMuted       bool
	Published         bool
	MutedParticipants []string // sorted defensive copy
}

// CallState is a unified, deep-copied snapshot of the call's state.
type CallState struct {
	Connection        ClientState
	SessionID         string
	SelfParticipantID uint32
	Generation        uint32
	Participants      []ParticipantView
	Grants            *piccolopb.CallGrants
	Stats             CallStats
	Audio             AudioState
}

type dedupKey struct {
	sessionID     string
	participantID uint32
	trackID       uint32
}

type callRxTrack struct {
	trackID       uint32
	sourceEpoch   uint32
	ssrc          uint32
	packets       uint64
	recovered     uint64
	playedSamples uint64
	lastSeen      uint64
	baseExtSeq    int64
	maxExtSeq     int64
	hasBadSeq     bool
	badSeq        uint16
	sessionID     string
	participantID uint32
}

type subEntry[T any] struct {
	id uint64
	fn T
}

func addSub[T any](mu *sync.Mutex, nextID *uint64, subs *[]subEntry[T], fn T) uint64 {
	mu.Lock()
	*nextID++
	id := *nextID
	*subs = append(*subs, subEntry[T]{id: id, fn: fn})
	mu.Unlock()
	return id
}

func removeSub[T any](subs []subEntry[T], id uint64) []subEntry[T] {
	for i, s := range subs {
		if s.id == id {
			return slices.Delete(subs, i, i+1)
		}
	}
	return subs
}

// AudioController manages local Opus publishing, muting, local output/participant
// mutes, and inbound audio subscriptions. Exposed at Call.Audio.
type AudioController struct {
	call *Call
}

// SetMuted updates the local mute state and republishes the audio track's muted
// flag if an audio track has been published. Rolls back local mute state and
// emits no state change if republishing fails.
func (a *AudioController) SetMuted(ctx context.Context, muted bool) error {
	c := a.call
	conn := c.client.State()
	c.mu.Lock()
	prev := c.muted
	changed := prev != muted
	c.muted = muted
	c.muteRev++
	myRev := c.muteRev
	if muted {
		c.awaitingGrant = false
		c.ignoresRevocation = false
		c.txPrevLen = 0
		c.inDTXSilence = false
		c.nextMarker = true
	}
	wasPublished := c.published
	pub := wasPublished || (c.audio.Publish && !muted && conn == StateAttached && c.canPublishLocked(conn))
	c.mu.Unlock()

	if pub {
		if err := c.client.Publish(ctx, []*piccolopb.Track{c.audioTrack(muted)}); err != nil {
			var syncMute bool
			var syncRev uint64
			c.mu.Lock()
			if c.muteRev == myRev {
				c.muted = prev
				syncMute = true
				syncRev = myRev
			}
			c.mu.Unlock()
			if syncMute {
				c.syncLevelMute(syncRev, prev)
			}
			return err
		}
		if !wasPublished {
			c.mu.Lock()
			if c.muteRev == myRev && !c.closed {
				c.published = true
				changed = true
			}
			c.mu.Unlock()
		}
	}
	c.syncLevelMute(myRev, muted)
	if changed {
		c.emitState()
	}
	return nil
}

// Muted reports whether the local audio track is muted.
func (a *AudioController) Muted() bool {
	c := a.call
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.muted
}

// SetOutputMuted toggles local output muting. When muted, OnAudio callbacks are
// suppressed.
func (a *AudioController) SetOutputMuted(muted bool) {
	c := a.call
	c.mu.Lock()
	changed := c.outputMuted != muted
	c.outputMuted = muted
	c.mu.Unlock()
	if changed {
		c.emitState()
	}
}

// OutputMuted reports whether local audio output is muted.
func (a *AudioController) OutputMuted() bool {
	c := a.call
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.outputMuted
}

// SetParticipantMuted locally mutes or unmutes inbound audio from sessionID.
// Inbound RTP packets for muted participants are dropped before OnAudio.
func (a *AudioController) SetParticipantMuted(sessionID string, muted bool) {
	if sessionID == "" {
		return
	}
	c := a.call
	var removedSSRCs []uint32
	c.mu.Lock()
	_, exists := c.mutedParticipants[sessionID]
	changed := false
	if muted && !exists {
		c.mutedParticipants[sessionID] = struct{}{}
		changed = true
	} else if !muted && exists {
		delete(c.mutedParticipants, sessionID)
		changed = true
	}
	if changed {
		c.levelMu.Lock()
		if !c.levelClosed {
			if muted {
				if c.levelMutedSessions == nil {
					c.levelMutedSessions = make(map[string]struct{})
				}
				c.levelMutedSessions[sessionID] = struct{}{}
				removedSSRCs = c.levelMeter.removeSession(sessionID)
			} else {
				delete(c.levelMutedSessions, sessionID)
			}
		}
		c.levelMu.Unlock()
	}
	c.mu.Unlock()
	if changed {
		c.removeAllDecoderSSRCs(removedSSRCs)
		c.emitState()
	}
}

// IsParticipantMuted reports whether sessionID is locally muted.
func (a *AudioController) IsParticipantMuted(sessionID string) bool {
	if sessionID == "" {
		return false
	}
	c := a.call
	c.mu.Lock()
	_, ok := c.mutedParticipants[sessionID]
	c.mu.Unlock()
	return ok
}

// OpusBitrate returns the recommended encoder bitrate in bits per second
// for the current RED depth. Apply it before encoding the next WriteOpus payload.
func (a *AudioController) OpusBitrate(base uint32) uint32 {
	const floor = 12_000
	c := a.call
	if c.audio.DisableRED || c.client.Transport() != "quic" {
		return max(base, floor)
	}
	c.mu.Lock()
	depth := c.adaptiveRed.Depth(c.nowMs())
	c.mu.Unlock()
	switch depth {
	case 1:
		base = uint32(min(uint64(base)*3, 1<<32-1) / 4)
	case 2:
		base = uint32(min(uint64(base)*5, 1<<32-1) / 8)
	case 3:
		base /= 2
	}
	return max(base, floor)
}

// WriteOpus RTP-packetizes opusPayload with an incrementing sequence number and
// timestamp and sends it on FlowRTP. durationSamples defaults to 960 when 0.
// Returns false when empty, muted, not published, or dropped by the transport.
func (a *AudioController) WriteOpus(opusPayload []byte, durationSamples uint32) bool {
	if len(opusPayload) == 0 {
		return false
	}
	if durationSamples == 0 {
		durationSamples = defaultOpusFrameSamples
	}
	c := a.call
	if !c.client.canSendAudio() {
		return false
	}
	conn := c.client.State()
	c.mu.Lock()
	if !c.published || !c.canPublishLocked(conn) {
		c.txPrevLen = 0
		c.inDTXSilence = false
		c.nextMarker = false
		c.mu.Unlock()
		return false
	}
	if c.muted {
		c.rtpTS += durationSamples
		c.txPrevLen = 0
		c.inDTXSilence = false
		c.nextMarker = true
		c.mu.Unlock()
		return false
	}
	dtx := opusSilence(opusPayload)
	if dtx && c.inDTXSilence && len(opusPayload) <= 1 {
		c.rtpTS += durationSamples
		c.nextMarker = true
		c.mu.Unlock()
		return false
	}
	seq := c.rtpSeq
	ts := c.rtpTS
	c.rtpSeq = seq + 1
	c.rtpTS = ts + durationSamples
	if dtx {
		c.txPrevLen = 0
		c.inDTXSilence = true
		c.mu.Unlock()
		var pktBuf [quicmedia.MaxRTPDatagram]byte
		total := quicmedia.MinRTP + len(opusPayload)
		var pkt []byte
		if total <= len(pktBuf) {
			pkt = pktBuf[:total]
		} else {
			pkt = make([]byte, total)
		}
		pkt[0] = 0x80
		pkt[1] = c.audio.PayloadType & 0x7f
		binary.BigEndian.PutUint16(pkt[2:4], seq)
		binary.BigEndian.PutUint32(pkt[4:8], ts)
		binary.BigEndian.PutUint32(pkt[8:12], c.audio.SSRC)
		copy(pkt[quicmedia.MinRTP:], opusPayload)
		ok := c.client.SendRTP(pkt)
		if !ok {
			c.uplinkDrops.Add(1)
			c.mu.Lock()
			if c.rtpSeq == seq+1 {
				c.inDTXSilence = false
			}
			c.txPrevLen = 0
			c.mu.Unlock()
		}
		return ok
	}
	c.inDTXSilence = false
	marker := c.nextMarker
	c.nextMarker = false
	c.txHistory.Store(seq, ts, marker, opusPayload)
	nowMs := c.nowMs()
	targetDepth := int(c.adaptiveRed.Depth(nowMs))

	var prevBufs [3][1023]byte
	var prevBlocks [3]quicmedia.REDBlock
	prevCount := 0
	if targetDepth > 0 && c.txPrevLen > 0 {
		maxBack := targetDepth
		if maxBack > c.txPrevLen {
			maxBack = c.txPrevLen
		}
		if maxBack > 3 {
			maxBack = 3
		}
		var slots [3]int
		expSeq := seq - 1
		for step := 0; step < maxBack; step++ {
			idx := c.txPrevLen - 1 - step
			f := c.txPrev[idx]
			if f.seq == expSeq && len(f.payload) > 0 && len(f.payload) <= len(prevBufs[0]) {
				slots[prevCount] = idx
				prevCount++
				expSeq--
			} else {
				break
			}
		}
		for i := 0; i < prevCount; i++ {
			f := c.txPrev[slots[prevCount-1-i]]
			n := copy(prevBufs[i][:], f.payload)
			prevBlocks[i] = quicmedia.REDBlock{TS: f.ts, Payload: prevBufs[i][:n]}
		}
	}
	if len(opusPayload) <= len(prevBufs[0]) {
		if c.txPrevLen == 0 || c.txPrev[c.txPrevLen-1].seq != seq-1 {
			c.txPrevLen = 0
		}
		dst := c.txPrevLen
		if dst < 3 {
			c.txPrevLen++
		} else {
			c.txPrev[0], c.txPrev[1], c.txPrev[2] = c.txPrev[1], c.txPrev[2], c.txPrev[0]
			dst = 2
		}
		c.txPrev[dst].seq = seq
		c.txPrev[dst].ts = ts
		c.txPrev[dst].payload = append(c.txPrev[dst].payload[:0], opusPayload...)
	} else {
		c.txPrevLen = 0
	}
	c.mu.Unlock()

	var pktBuf [quicmedia.MaxRTPDatagram]byte
	var pkt []byte
	if !c.audio.DisableRED && prevCount > 0 && c.client.Transport() == "quic" {
		maxRTP := c.client.MaxRTPSize()
		if maxRTP <= 0 {
			maxRTP = quicmedia.MaxRTPDatagram
		}
		if red, ok := quicmedia.PackREDMultiIntoCap(
			pktBuf[:0],
			c.audio.REDPayloadType,
			c.audio.PayloadType,
			marker,
			seq,
			ts,
			c.audio.SSRC,
			prevBlocks[:prevCount],
			opusPayload,
			maxRTP,
		); ok {
			pkt = red
		}
	}
	if pkt == nil {
		total := quicmedia.MinRTP + len(opusPayload)
		if total <= len(pktBuf) {
			pkt = pktBuf[:total]
		} else {
			pkt = make([]byte, total)
		}
		pkt[0] = 0x80
		pkt[1] = c.audio.PayloadType & 0x7f
		if marker {
			pkt[1] |= 0x80
		}
		binary.BigEndian.PutUint16(pkt[2:4], seq)
		binary.BigEndian.PutUint32(pkt[4:8], ts)
		binary.BigEndian.PutUint32(pkt[8:12], c.audio.SSRC)
		copy(pkt[quicmedia.MinRTP:], opusPayload)
	}

	ok := c.client.SendRTP(pkt)
	if !ok {
		c.uplinkDrops.Add(1)
	}
	return ok
}

// OnAudio registers a callback for parsed, routed, deduplicated inbound RTP
// audio packets. Returns an idempotent unsubscribe function.
func (a *AudioController) OnAudio(fn func(InboundAudioPacket)) (unsubscribe func()) {
	if fn == nil {
		return func() {}
	}
	c := a.call
	c.mu.Lock()
	c.nextSubID++
	id := c.nextSubID
	next := make([]subEntry[func(InboundAudioPacket)], len(c.audioSubs)+1)
	copy(next, c.audioSubs)
	next[len(c.audioSubs)] = subEntry[func(InboundAudioPacket)]{id: id, fn: fn}
	c.audioSubs = next
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		for i, s := range c.audioSubs {
			if s.id == id {
				if len(c.audioSubs) == 1 {
					c.audioSubs = nil
				} else {
					next := make([]subEntry[func(InboundAudioPacket)], len(c.audioSubs)-1)
					copy(next, c.audioSubs[:i])
					copy(next[i:], c.audioSubs[i+1:])
					c.audioSubs = next
				}
				break
			}
		}
		c.mu.Unlock()
	}
}

// CanPublish reports whether the current call grants permit audio publishing.
func (a *AudioController) CanPublish() bool {
	c := a.call
	conn := c.client.State()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.canPublishLocked(conn)
}

// State returns a snapshot of the local audio state.
func (a *AudioController) State() AudioState {
	c := a.call
	conn := c.client.State()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.audioStateLocked(conn)
}

// Call wraps Client with unified state, namespaced audio controls (Call.Audio),
// routed & deduplicated inbound audio delivery, JSON/binary custom events,
// participant callbacks, and periodic/final QST1 reporting. All methods are
// safe for concurrent use and never hold internal locks while invoking callbacks.
type Call struct {
	// Audio exposes local publishing, muting, and inbound audio controls.
	Audio *AudioController

	client        *Client
	audio         CallAudioConfig
	statsInterval time.Duration
	monoStart     time.Time

	mu                sync.Mutex
	sessionID         string
	selfParticipantID uint32
	grants            *piccolopb.CallGrants
	lastAttachedUpd   *piccolopb.SessionUpdate
	published         bool
	awaitingGrant     bool
	ignoresRevocation bool
	muted             bool
	muteRev           uint64
	outputMuted       bool
	mutedParticipants map[string]struct{}
	rtpSeq            uint16
	rtpTS             uint32
	rtxSeq            uint16
	txHistory         quicmedia.RTXHistory
	adaptiveRed       quicmedia.AdaptiveRED
	inDTXSilence      bool
	nextMarker        bool
	txPrev            [3]struct {
		seq     uint16
		ts      uint32
		payload []byte
	}
	txPrevLen       int
	dedup           map[dedupKey]*quicmedia.RTPSeqDedup
	nackTrackers    map[uint32]*quicmedia.NackTracker
	rxTracks        map[uint32]*callRxTrack
	nextSourceEpoch uint32
	rxOrder         uint64

	nextSubID uint64
	audioSubs []subEntry[func(InboundAudioPacket)]
	partSubs  []subEntry[func([]ParticipantView)]
	eventSubs map[string][]subEntry[func([]byte)]
	stateSubs []subEntry[func(CallState)]

	statsStarted bool
	statsStop    chan struct{}
	statsDone    chan struct{}
	closed       bool
	joinStarted  bool
	left         bool
	leaveGID     uint64
	leaveDone    chan struct{}

	rxPackets         atomic.Uint64
	duplicatesDropped atomic.Uint64
	uplinkDrops       atomic.Uint32
	statsSeq          atomic.Uint64
	lastRTTNanos      atomic.Int64

	levelActive             atomic.Bool
	levelGen                atomic.Uint64
	levelMu                 sync.Mutex
	levelWorkerGIDs         map[uint64]struct{}
	levelMeter              levelMeter
	levelHandler            func([]AudioLevel)
	levelInterval           time.Duration
	levelLastFlushMs        uint64
	levelLocalMuted         bool
	levelMuteRev            uint64
	levelMutedSessions      map[string]struct{}
	levelLiveIdentities     map[uint32]struct{ userID, sessionID string }
	levelDepartedIdentities map[uint32]struct {
		userID    string
		sessionID string
		seq       uint64
	}
	levelDepartedSeq     uint64
	levelStop            chan struct{}
	levelDone            chan struct{}
	levelResetCh         chan time.Duration
	levelClosed          bool
	levelDecMu           sync.Mutex
	levelDecScratch      []float32
	afterStateUnlockHook func()
}

// NewCall constructs a Call in StateIdle. Call Join to connect.
func NewCall(cfg CallConfig) *Call {
	audio := cfg.Audio
	if audio.TrackID == 0 {
		audio.TrackID = defaultAudioTrackID
	}
	if audio.SSRC == 0 {
		audio.SSRC = randomDistinctSSRC(0)
	}
	if audio.PayloadType == 0 {
		audio.PayloadType = quicmedia.DefaultPayloadType
	}
	if audio.DisableRED {
		audio.REDPayloadType = 0
	} else if audio.REDPayloadType == 0 {
		audio.REDPayloadType = quicmedia.REDPayloadType
	}
	if audio.DisableRTX {
		audio.RTXPayloadType = 0
		audio.RTXSSRC = 0
	} else {
		if audio.RTXPayloadType == 0 {
			audio.RTXPayloadType = quicmedia.RTXPayloadType
		}
		if audio.RTXSSRC == 0 || audio.RTXSSRC == audio.SSRC {
			audio.RTXSSRC = randomDistinctSSRC(audio.SSRC)
		}
	}
	if audio.ClockRate == 0 {
		audio.ClockRate = defaultAudioClockRate
	}
	if audio.Channels == 0 {
		audio.Channels = defaultAudioChannels
	}
	if audio.DisableAudioLevelExt {
		audio.AudioLevelExtID = 0
	} else if audio.AudioLevelExtID == 0 {
		audio.AudioLevelExtID = DefaultAudioLevelExtID
	}

	codecs := cfg.Codecs
	if len(codecs) == 0 {
		codecs = []piccolopb.CodecId{piccolopb.CodecId_CODEC_ID_OPUS}
	}

	statsInterval := cfg.StatsInterval
	switch {
	case statsInterval == 0:
		statsInterval = defaultCallStatsInterval
	case statsInterval < 0:
		statsInterval = 0
	}

	var seed [8]byte
	rand.Read(seed[:])
	c := &Call{
		monoStart:         time.Now(),
		rtpSeq:            binary.BigEndian.Uint16(seed[:2]),
		rtxSeq:            binary.BigEndian.Uint16(seed[2:4]),
		rtpTS:             binary.BigEndian.Uint32(seed[4:]),
		audio:             audio,
		statsInterval:     statsInterval,
		mutedParticipants: make(map[string]struct{}),
		dedup:             make(map[dedupKey]*quicmedia.RTPSeqDedup),
		nackTrackers:      make(map[uint32]*quicmedia.NackTracker),
		rxTracks:          make(map[uint32]*callRxTrack),
		eventSubs:         make(map[string][]subEntry[func([]byte)]),
	}
	c.Audio = &AudioController{call: c}
	c.client = NewClient(ClientConfig{
		URL:              cfg.URL,
		CallCID:          cfg.CallCID,
		UnifiedSessionID: cfg.UnifiedSessionID,
		ClientDetails:    cfg.ClientDetails,
		Codecs:           codecs,
		IncludeMetadata:  cfg.IncludeMetadata,
		Connector:        cfg.Connector,
		Tokens:           cfg.Tokens,
		Listener:         callListener{call: c},
		AllowMigrate:     cfg.AllowMigrate,
		HandoverOverlap:  cfg.HandoverOverlap,
		ReconnectBackoff: cfg.ReconnectBackoff,
		MaxBackoff:       cfg.MaxBackoff,
		MaxRetries:       cfg.MaxRetries,
	})
	c.client.SetMediaSink(callMediaSink{call: c})
	return c
}

// Join attaches to the call and starts the periodic QST1 loop if enabled. With
// Audio.Publish, Attach itself declares the Opus track, so WriteOpus works as soon
// as Attach is sent, one round trip before Join returns.
func (c *Call) Join(ctx context.Context) error {
	c.mu.Lock()
	if c.joinStarted || c.left || c.closed || c.client.State() != StateIdle {
		c.mu.Unlock()
		return ErrInvalid
	}
	c.joinStarted = true
	c.mu.Unlock()
	if c.audio.Publish {
		if err := c.declareAudio(ctx); err != nil {
			c.mu.Lock()
			c.joinStarted = false
			c.mu.Unlock()
			return err
		}
	}
	if err := c.client.Join(ctx); err != nil {
		c.mu.Lock()
		c.published = false
		c.awaitingGrant = false
		c.ignoresRevocation = false
		c.mu.Unlock()
		return err
	}
	if c.audio.Publish {
		c.emitState()
	}
	c.startStatsLoop()
	return nil
}

func (c *Call) declareAudio(ctx context.Context) error {
	for {
		c.mu.Lock()
		muted := c.muted
		c.mu.Unlock()
		if err := c.client.Publish(ctx, []*piccolopb.Track{c.audioTrack(muted)}); err != nil {
			return err
		}
		c.mu.Lock()
		if c.muted == muted {
			c.published = true
			c.awaitingGrant = !muted
			c.ignoresRevocation = false
			c.mu.Unlock()
			return nil
		}
		c.mu.Unlock()
	}
}

// Leave idempotently stops the periodic QST1 loop, sends a final QST1 report
// with Final=true when media is active, and leaves the call.
func (c *Call) Leave(ctx context.Context) error {
	gid := currentGID()
	c.mu.Lock()
	if c.left {
		done := c.leaveDone
		self := gid != 0 && c.leaveGID == gid
		c.mu.Unlock()
		if !self && done != nil {
			c.client.mu.Lock()
			inCB := c.client.isCallbackGoroutineLocked(gid)
			c.client.mu.Unlock()
			inLevelCB := c.isLevelWorkerGID(gid)
			if !inCB && !inLevelCB {
				select {
				case <-done:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return nil
	}
	c.left = true
	c.leaveGID = gid
	done := make(chan struct{})
	c.leaveDone = done
	stopCh := c.statsStop
	statsDone := c.statsDone
	c.statsStop = nil
	c.statsDone = nil
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.leaveGID = 0
		c.mu.Unlock()
		close(done)
	}()
	if stopCh != nil {
		close(stopCh)
	}
	if statsDone != nil {
		select {
		case <-statsDone:
		case <-ctx.Done():
		}
	}
	final := c.buildStatsReport(true)
	c.stopAudioLevels(ctx, true)
	return c.client.Leave(ctx, &final)
}

// SetAudioLevelHandler registers the single smoothed audio level handler
// (including local participant levels). Passing nil disables metering and stops
// the background ticker goroutine.
func (c *Call) SetAudioLevelHandler(interval time.Duration, fn func([]AudioLevel)) {
	if fn == nil {
		c.levelMu.Lock()
		c.levelGen.Add(1)
		c.levelHandler = nil
		c.levelActive.Store(false)
		c.levelLastFlushMs = 0
		ssrcs := c.levelMeter.allSSRCs()
		c.levelMeter.reset()
		stopCh := c.levelStop
		doneCh := c.levelDone
		c.levelStop = nil
		c.levelDone = nil
		c.levelResetCh = nil
		c.levelMu.Unlock()
		if stopCh != nil {
			close(stopCh)
		}
		if doneCh != nil {
			gid := currentGID()
			if !c.isLevelWorkerGID(gid) {
				<-doneCh
			}
		}
		c.removeAllDecoderSSRCs(ssrcs)
		return
	}
	clamped := clampAudioLevelInterval(interval)
	snap := c.client.Snapshot()
	c.levelMu.Lock()
	if c.levelClosed {
		c.levelMu.Unlock()
		return
	}
	c.seedLevelIdentitiesLocked(snap.Participants)
	c.levelHandler = fn
	intervalChanged := c.levelInterval != clamped
	c.levelInterval = clamped
	if c.levelLastFlushMs == 0 {
		c.levelLastFlushMs = c.nowMs()
	}
	c.levelActive.Store(true)
	startNew := c.levelStop == nil
	var stopCh, doneCh chan struct{}
	var resetCh chan time.Duration
	if startNew {
		stopCh = make(chan struct{})
		doneCh = make(chan struct{})
		resetCh = make(chan time.Duration, 1)
		c.levelStop = stopCh
		c.levelDone = doneCh
		c.levelResetCh = resetCh
	} else if intervalChanged && c.levelResetCh != nil {
		select {
		case <-c.levelResetCh:
		default:
		}
		c.levelResetCh <- clamped
	}
	c.levelMu.Unlock()

	if startNew {
		go c.runAudioLevelLoop(clamped, stopCh, doneCh, resetCh)
	}
}

// ObservePCM feeds decoded remote PCM samples for participantID/trackID into the
// audio level meter. Ignored when disabled or when RFC 6464 extensions are active
// for that track.
func (c *Call) ObservePCM(participantID, trackID uint32, pcm []float32) {
	if !c.levelActive.Load() || len(pcm) == 0 {
		return
	}
	gen := c.levelGen.Load()
	sessionID := c.client.store.ParticipantSessionID(participantID)
	rms := computePCMRMS(pcm)
	c.levelMu.Lock()
	if c.levelHandler == nil || c.levelClosed || c.levelGen.Load() != gen {
		c.levelMu.Unlock()
		return
	}
	if sessionID != "" {
		if _, muted := c.levelMutedSessions[sessionID]; muted {
			c.levelMu.Unlock()
			return
		}
	}
	nowMs := c.nowMs()
	displaced := c.levelMeter.recordRMS(participantID, trackID, 0, sessionID, rms, true, nowMs)
	c.levelMu.Unlock()
	if displaced != 0 {
		c.removeDecoderSSRC(displaced)
	}
}

// ObserveLocalPCM feeds local microphone PCM samples into the audio level meter.
// Ignored when disabled or locally muted.
func (c *Call) ObserveLocalPCM(pcm []float32) {
	if !c.levelActive.Load() || len(pcm) == 0 {
		return
	}
	rms := computePCMRMS(pcm)
	c.levelMu.Lock()
	if c.levelHandler == nil || c.levelClosed || c.levelLocalMuted {
		c.levelMu.Unlock()
		return
	}
	c.levelMeter.recordLocalRMS(rms)
	c.levelMu.Unlock()
}

func (c *Call) isLevelWorkerGID(gid uint64) bool {
	if gid == 0 {
		return false
	}
	c.levelMu.Lock()
	_, ok := c.levelWorkerGIDs[gid]
	c.levelMu.Unlock()
	return ok
}

func (c *Call) runAudioLevelLoop(interval time.Duration, stopCh, doneCh chan struct{}, resetCh <-chan time.Duration) {
	gid := currentGID()
	if gid != 0 {
		c.levelMu.Lock()
		if c.levelWorkerGIDs == nil {
			c.levelWorkerGIDs = make(map[uint64]struct{})
		}
		c.levelWorkerGIDs[gid] = struct{}{}
		c.levelMu.Unlock()
	}
	defer func() {
		if gid != 0 {
			c.levelMu.Lock()
			delete(c.levelWorkerGIDs, gid)
			c.levelMu.Unlock()
		}
		close(doneCh)
	}()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stopCh:
			return
		case next := <-resetCh:
			t.Reset(next)
		case <-t.C:
			c.flushAudioLevels(stopCh)
			select {
			case <-stopCh:
				return
			default:
			}
		}
	}
}

func (c *Call) flushAudioLevels(stopCh chan struct{}) {
	nowMs := c.nowMs()
	c.mu.Lock()
	localPID := c.selfParticipantID
	localSID := c.sessionID
	c.mu.Unlock()

	c.levelMu.Lock()
	fn := c.levelHandler
	if fn == nil || c.levelClosed || c.levelStop != stopCh {
		c.levelMu.Unlock()
		return
	}
	dtMs := uint32(c.levelInterval / time.Millisecond)
	if c.levelLastFlushMs != 0 && nowMs > c.levelLastFlushMs {
		elapsed := nowMs - c.levelLastFlushMs
		if elapsed > 2000 {
			elapsed = 2000
		}
		dtMs = uint32(elapsed)
	}
	c.levelLastFlushMs = nowMs
	levels := c.levelMeter.flush(dtMs, localPID, localSID, c.audio.TrackID, c.audio.SSRC)
	c.levelMu.Unlock()
	if len(levels) == 0 {
		return
	}
	sortAudioLevels(levels)
	snap := c.client.Snapshot()
	byID := make(map[uint32]ParticipantView, len(snap.Participants))
	for _, p := range snap.Participants {
		byID[p.ParticipantID] = p
	}
	c.levelMu.Lock()
	var evict []uint32
	for i := range levels {
		pid := levels[i].ParticipantID
		if pid == 0 {
			continue
		}
		if p, ok := byID[pid]; ok {
			levels[i].UserID = p.UserID
			if levels[i].SessionID == "" {
				levels[i].SessionID = p.SessionID
			}
		} else if cached, ok := c.levelDepartedIdentities[pid]; ok {
			if levels[i].UserID == "" {
				levels[i].UserID = cached.userID
			}
			if levels[i].SessionID == "" {
				levels[i].SessionID = cached.sessionID
			}
			if !levels[i].IsLocal && levels[i].Level == 0 && !levels[i].IsSpeaking {
				evict = append(evict, pid)
			}
		} else if cached, ok := c.levelLiveIdentities[pid]; ok {
			if levels[i].UserID == "" {
				levels[i].UserID = cached.userID
			}
			if levels[i].SessionID == "" {
				levels[i].SessionID = cached.sessionID
			}
		}
	}
	for _, pid := range evict {
		delete(c.levelDepartedIdentities, pid)
	}
	c.levelMu.Unlock()
	fn(levels)
}

func (c *Call) syncLevelMute(rev uint64, muted bool) {
	c.levelMu.Lock()
	if rev >= c.levelMuteRev {
		c.levelMuteRev = rev
		c.levelLocalMuted = muted
		if muted {
			c.levelMeter.forceLocalSilence()
		}
	}
	c.levelMu.Unlock()
}

func (c *Call) stopAudioLevels(ctx context.Context, wait bool) {
	c.levelMu.Lock()
	c.levelGen.Add(1)
	c.levelClosed = true
	c.levelHandler = nil
	c.levelActive.Store(false)
	c.levelLastFlushMs = 0
	ssrcs := c.levelMeter.allSSRCs()
	c.levelMeter.reset()
	clear(c.levelMutedSessions)
	clear(c.levelLiveIdentities)
	clear(c.levelDepartedIdentities)
	stopCh := c.levelStop
	doneCh := c.levelDone
	c.levelStop = nil
	c.levelDone = nil
	c.levelResetCh = nil
	c.levelMu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	if wait && doneCh != nil {
		gid := currentGID()
		if !c.isLevelWorkerGID(gid) {
			if ctx == nil {
				<-doneCh
			} else {
				select {
				case <-doneCh:
				case <-ctx.Done():
				}
			}
		}
	}
	c.removeAllDecoderSSRCs(ssrcs)
}

func (c *Call) removeDecoderSSRC(ssrc uint32) {
	if c.audio.AudioLevelDecoder == nil || ssrc == 0 {
		return
	}
	c.levelDecMu.Lock()
	c.levelMu.Lock()
	active := !c.levelClosed && c.levelHandler != nil && c.levelMeter.hasSSRC(ssrc)
	c.levelMu.Unlock()
	if !active {
		c.audio.AudioLevelDecoder.RemoveSSRC(ssrc)
	}
	c.levelDecMu.Unlock()
}

func (c *Call) removeAllDecoderSSRCs(ssrcs []uint32) {
	if c.audio.AudioLevelDecoder == nil || len(ssrcs) == 0 {
		return
	}
	c.levelDecMu.Lock()
	for _, ssrc := range ssrcs {
		if ssrc == 0 {
			continue
		}
		c.levelMu.Lock()
		active := !c.levelClosed && c.levelHandler != nil && c.levelMeter.hasSSRC(ssrc)
		c.levelMu.Unlock()
		if !active {
			c.audio.AudioLevelDecoder.RemoveSSRC(ssrc)
		}
	}
	c.levelDecMu.Unlock()
}

func (c *Call) parseAudioLevelExt(raw []byte) (quicmedia.AudioLevelExt, bool) {
	if !c.levelActive.Load() || c.audio.DisableAudioLevelExt || c.audio.AudioLevelExtID == 0 {
		return quicmedia.AudioLevelExt{}, false
	}
	return quicmedia.ParseAudioLevelExt(raw, c.audio.AudioLevelExtID)
}

// State returns a unified, deep-copied snapshot of the call state.
func (c *Call) State() CallState {
	return c.stateSnapshot()
}

// Connection returns the current ClientState FSM value.
func (c *Call) Connection() ClientState {
	return c.client.State()
}

// OnState registers a callback invoked with a deep-copied CallState snapshot
// whenever connection, session/grants, participants, stats quality, or audio
// state changes. Returns an idempotent unsubscribe function.
func (c *Call) OnState(fn func(CallState)) (unsubscribe func()) {
	if fn == nil {
		return func() {}
	}
	id := addSub(&c.mu, &c.nextSubID, &c.stateSubs, fn)
	return func() {
		c.mu.Lock()
		c.stateSubs = removeSub(c.stateSubs, id)
		c.mu.Unlock()
	}
}

// Send sends a reliable CustomEvent. payload may be nil, []byte, string, or any
// JSON-marshalable value.
func (c *Call) Send(ctx context.Context, name string, payload any) error {
	data, err := encodeEventPayload(payload)
	if err != nil {
		return err
	}
	return c.client.SendEvent(ctx, name, data)
}

// SendUnreliable sends a best-effort CustomEvent over FlowEphemeral. payload
// may be nil, []byte, string, or any JSON-marshalable value.
func (c *Call) SendUnreliable(name string, payload any) bool {
	data, err := encodeEventPayload(payload)
	if err != nil {
		return false
	}
	return c.client.SendUnreliableEvent(name, data)
}

// OnEvent registers a callback for incoming CustomEvents with the given name.
// Returns an idempotent unsubscribe function.
func (c *Call) OnEvent(name string, fn func(data []byte)) (unsubscribe func()) {
	if fn == nil {
		return func() {}
	}
	c.mu.Lock()
	c.nextSubID++
	id := c.nextSubID
	c.eventSubs[name] = append(c.eventSubs[name], subEntry[func([]byte)]{id: id, fn: fn})
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		if subs := removeSub(c.eventSubs[name], id); len(subs) == 0 {
			delete(c.eventSubs, name)
		} else {
			c.eventSubs[name] = subs
		}
		c.mu.Unlock()
	}
}

// OnParticipants registers a callback invoked with the latest committed
// participant list whenever CallState changes. Returns an unsubscribe function.
func (c *Call) OnParticipants(fn func([]ParticipantView)) (unsubscribe func()) {
	if fn == nil {
		return func() {}
	}
	id := addSub(&c.mu, &c.nextSubID, &c.partSubs, fn)
	return func() {
		c.mu.Lock()
		c.partSubs = removeSub(c.partSubs, id)
		c.mu.Unlock()
	}
}

// Participants returns a slice copy of the currently committed participants.
func (c *Call) Participants() []ParticipantView {
	return slices.Clone(c.client.Snapshot().Participants)
}

// Stats returns current lifecycle, inbound audio, and quality metrics.
func (c *Call) Stats() CallStats {
	state := c.client.State()
	rtt := time.Duration(c.lastRTTNanos.Load())
	return CallStats{
		State:             state,
		Generation:        c.client.Generation(),
		RxPackets:         c.rxPackets.Load(),
		DuplicatesDropped: c.duplicatesDropped.Load(),
		Quality:           classifyQuality(state, rtt),
	}
}

// Client returns the underlying low-level Piccolo Client.
func (c *Call) Client() *Client { return c.client }

// NetworkChanged triggers an immediate make-before-break handover on the
// active SFU URL or wakes reconnect backoff immediately.
func (c *Call) NetworkChanged(ctx context.Context) error {
	return c.client.NetworkChanged(ctx)
}

func (c *Call) canPublishLocked(conn ClientState) bool {
	if conn == StateClosed {
		return false
	}
	if c.grants != nil {
		return c.grants.CanPublishAudio
	}
	return true
}

func (c *Call) audioStateLocked(conn ClientState) AudioState {
	var mutedParts []string
	if len(c.mutedParticipants) > 0 {
		mutedParts = make([]string, 0, len(c.mutedParticipants))
		for sid := range c.mutedParticipants {
			mutedParts = append(mutedParts, sid)
		}
		slices.Sort(mutedParts)
	}
	return AudioState{
		CanPublish:        c.canPublishLocked(conn),
		Muted:             c.muted,
		OutputMuted:       c.outputMuted,
		Published:         c.published,
		MutedParticipants: mutedParts,
	}
}

func (c *Call) stateSnapshot() CallState {
	conn := c.client.State()
	gen := c.client.Generation()
	parts := cloneParticipantViews(c.client.Snapshot().Participants)
	rtt := time.Duration(c.lastRTTNanos.Load())
	stats := CallStats{
		State:             conn,
		Generation:        gen,
		RxPackets:         c.rxPackets.Load(),
		DuplicatesDropped: c.duplicatesDropped.Load(),
		Quality:           classifyQuality(conn, rtt),
	}

	c.mu.Lock()
	sessionID := c.sessionID
	selfID := c.selfParticipantID
	var grants *piccolopb.CallGrants
	if c.grants != nil {
		grants = proto.Clone(c.grants).(*piccolopb.CallGrants)
	}
	audio := c.audioStateLocked(conn)
	c.mu.Unlock()

	return CallState{
		Connection:        conn,
		SessionID:         sessionID,
		SelfParticipantID: selfID,
		Generation:        gen,
		Participants:      parts,
		Grants:            grants,
		Stats:             stats,
		Audio:             audio,
	}
}

func (c *Call) emitState() {
	c.mu.Lock()
	if len(c.stateSubs) == 0 {
		c.mu.Unlock()
		return
	}
	subs := slices.Clone(c.stateSubs)
	c.mu.Unlock()

	snap := c.stateSnapshot()
	for i, s := range subs {
		st := snap
		if i < len(subs)-1 {
			st = cloneCallStateView(snap)
		}
		s.fn(st)
	}
}

func (c *Call) audioTrack(muted bool) *piccolopb.Track {
	return &piccolopb.Track{
		TrackId:   c.audio.TrackID,
		TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
		Muted:     muted,
		Encodings: []*piccolopb.Encoding{{
			Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
			PayloadType:    uint32(c.audio.PayloadType),
			RedPayloadType: uint32(c.audio.REDPayloadType),
			RtxPayloadType: uint32(c.audio.RTXPayloadType),
			ClockRate:      c.audio.ClockRate,
			Channels:       c.audio.Channels,
			Dtx:            !c.audio.DisableDTX,
			Fmtp:           quicmedia.DefaultOpusFmtp,
		}},
		Layers: []*piccolopb.Layer{{
			Ssrc:    c.audio.SSRC,
			RtxSsrc: c.audio.RTXSSRC,
		}},
	}
}

func (c *Call) startStatsLoop() {
	if c.statsInterval <= 0 || c.client.State() == StateClosed {
		return
	}
	c.mu.Lock()
	if c.left || c.closed || c.statsStarted {
		c.mu.Unlock()
		return
	}
	c.statsStarted = true
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	c.statsStop = stopCh
	c.statsDone = doneCh
	c.mu.Unlock()

	go func() {
		defer close(doneCh)
		t := time.NewTicker(c.statsInterval)
		defer t.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-t.C:
				_ = c.client.SendStats(c.buildStatsReport(false))
			}
		}
	}()
}

func (c *Call) buildStatsReport(final bool) quicmedia.StatsReport {
	c.mu.Lock()
	var tracks []quicmedia.TrackRxStats
	if len(c.rxTracks) > 0 {
		tracks = make([]quicmedia.TrackRxStats, 0, len(c.rxTracks))
		for _, tr := range c.rxTracks {
			var packetsLost uint32
			expected := uint64(tr.maxExtSeq - tr.baseExtSeq + 1)
			if expected > tr.packets {
				packetsLost = uint32(expected - tr.packets)
			}
			tracks = append(tracks, quicmedia.TrackRxStats{
				TrackID:          tr.trackID,
				SourceEpoch:      tr.sourceEpoch,
				PlayedMs:         uint32(tr.playedSamples / 48),
				PacketsLost:      packetsLost,
				PacketsRecovered: uint32(tr.recovered),
			})
		}
		slices.SortFunc(tracks, func(a, b quicmedia.TrackRxStats) int {
			return cmp.Compare(a.TrackID, b.TrackID)
		})
	}
	c.mu.Unlock()
	report := quicmedia.StatsReport{
		Seq:         c.statsSeq.Add(1),
		Final:       final,
		Tracks:      tracks,
		UplinkDrops: c.uplinkDrops.Load(),
	}
	var scratch [quicmedia.MaxStatsFrame]byte
	for len(report.Tracks) > 0 {
		if _, err := quicmedia.AppendStatsReport(scratch[:0], report); err == nil {
			break
		}
		report.Tracks = report.Tracks[:len(report.Tracks)-1]
	}
	return report
}

func (c *Call) applySessionUpdateLocked(upd *piccolopb.SessionUpdate) (changed bool, clearTracks bool) {
	if upd == nil {
		return false, false
	}
	if upd.Grants != nil {
		wasAwaiting := c.awaitingGrant
		c.awaitingGrant = false
		if !proto.Equal(c.grants, upd.Grants) {
			c.grants = proto.Clone(upd.Grants).(*piccolopb.CallGrants)
			changed = true
		}
		if !upd.Grants.CanPublishAudio {
			if c.published {
				c.published = false
				clearTracks = true
				changed = true
			}
			if wasAwaiting {
				c.ignoresRevocation = true
			}
		} else {
			c.ignoresRevocation = false
		}
	}
	var hasSpecificOpt, specificPaused bool
	var hasDefaultOpt, defaultPaused bool
	for _, opt := range upd.GetPublishOptions().GetPublishOptions() {
		if opt == nil || opt.TrackType != piccolopb.TrackType_TRACK_TYPE_AUDIO {
			continue
		}
		if opt.TrackId == c.audio.TrackID {
			hasSpecificOpt = true
			specificPaused = opt.Paused
		} else if opt.TrackId == 0 {
			hasDefaultOpt = true
			defaultPaused = opt.Paused
		}
	}
	if hasSpecificOpt {
		if c.muted != specificPaused {
			c.muted = specificPaused
			c.muteRev++
			changed = true
		}
	} else if hasDefaultOpt {
		if c.muted != defaultPaused {
			c.muted = defaultPaused
			c.muteRev++
			changed = true
		}
	}
	for _, rm := range upd.GetRemoteMutes() {
		if rm == nil || (rm.TrackId != 0 && rm.TrackId != c.audio.TrackID) {
			continue
		}
		if rm.Reason == piccolopb.TrackUnpublishReason_TRACK_UNPUBLISH_REASON_PERMISSION_REVOKED {
			if c.published {
				c.published = false
				clearTracks = true
				changed = true
			}
			if c.ignoresRevocation {
				c.ignoresRevocation = false
				continue
			}
		}
		if !c.muted {
			c.muted = true
			c.muteRev++
			c.txPrevLen = 0
			c.inDTXSilence = false
			changed = true
		}
	}
	return changed, clearTracks
}

func (c *Call) handleAttached(info AttachedInfo) {
	c.mu.Lock()
	c.sessionID = info.SessionID
	c.selfParticipantID = info.SelfParticipantID
	c.lastAttachedUpd = info.SessionUpdate
	_, clearTracks := c.applySessionUpdateLocked(info.SessionUpdate)
	isMuted := c.muted
	muteRev := c.muteRev
	c.mu.Unlock()
	c.syncLevelMute(muteRev, isMuted)
	if clearTracks {
		c.client.clearLocalTracks()
	}
	c.emitState()
}

func (c *Call) handleSessionUpdate(upd *piccolopb.SessionUpdate) {
	if upd == nil {
		return
	}
	c.mu.Lock()
	if c.lastAttachedUpd == upd {
		c.lastAttachedUpd = nil
		c.mu.Unlock()
		return
	}
	c.lastAttachedUpd = nil
	changed, clearTracks := c.applySessionUpdateLocked(upd)
	isMuted := c.muted
	muteRev := c.muteRev
	c.mu.Unlock()
	c.syncLevelMute(muteRev, isMuted)
	if clearTracks {
		c.client.clearLocalTracks()
	}
	if changed {
		c.emitState()
	}
}

func (c *Call) handleClosed() {
	c.mu.Lock()
	c.closed = true
	c.sessionID = ""
	c.selfParticipantID = 0
	c.grants = nil
	c.lastAttachedUpd = nil
	c.published = false
	c.awaitingGrant = false
	c.ignoresRevocation = false
	clear(c.mutedParticipants)
	clear(c.dedup)
	clear(c.nackTrackers)
	clear(c.rxTracks)
	c.txHistory.Reset()
	c.adaptiveRed.Reset()
	c.txPrevLen = 0
	c.inDTXSilence = false
	c.nextMarker = false
	stopCh := c.statsStop
	c.statsStop = nil
	c.mu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	c.stopAudioLevels(nil, false)
	c.emitState()
}

func (c *Call) handleStateChanged(snap CallSnapshot) {
	inbound := c.client.store.InboundTracks()
	c.mu.Lock()
	if len(c.nackTrackers) > 0 {
		activeSSRCs := make(map[uint32]struct{}, len(snap.Participants)+len(inbound))
		for _, p := range snap.Participants {
			for _, tr := range p.Tracks {
				if tr == nil {
					continue
				}
				for _, l := range tr.Layers {
					if l != nil && l.Ssrc != 0 {
						activeSSRCs[l.Ssrc] = struct{}{}
					}
				}
			}
		}
		for _, it := range inbound {
			if it.SSRC != 0 {
				activeSSRCs[it.SSRC] = struct{}{}
			}
		}
		for ssrc := range c.nackTrackers {
			if _, ok := activeSSRCs[ssrc]; !ok {
				delete(c.nackTrackers, ssrc)
			}
		}
	}
	var activeSessions map[string]struct{}
	var activeIDs map[uint32]struct{}
	if len(c.dedup) > 0 || len(c.rxTracks) > 0 || c.levelActive.Load() {
		activeSessions = make(map[string]struct{}, len(snap.Participants))
		activeIDs = make(map[uint32]struct{}, len(snap.Participants))
		for _, p := range snap.Participants {
			if p.SessionID != "" {
				activeSessions[p.SessionID] = struct{}{}
			}
			activeIDs[p.ParticipantID] = struct{}{}
		}
		isActive := func(sid string, pid uint32) bool {
			if sid != "" {
				_, ok := activeSessions[sid]
				return ok
			}
			_, ok := activeIDs[pid]
			return ok
		}
		for k := range c.dedup {
			if !isActive(k.sessionID, k.participantID) {
				delete(c.dedup, k)
			}
		}
		for rxID, tr := range c.rxTracks {
			if !isActive(tr.sessionID, tr.participantID) {
				delete(c.rxTracks, rxID)
			}
		}
	}
	subs := slices.Clone(c.partSubs)
	c.mu.Unlock()
	if hook := c.afterStateUnlockHook; hook != nil {
		hook()
	}

	var removedSSRCs []uint32
	c.levelMu.Lock()
	if !c.levelClosed {
		c.updateLevelIdentitiesLocked(snap.Participants)
		if c.levelActive.Load() {
			if activeIDs == nil {
				activeSessions = make(map[string]struct{}, len(snap.Participants))
				activeIDs = make(map[uint32]struct{}, len(snap.Participants))
				for _, p := range snap.Participants {
					if p.SessionID != "" {
						activeSessions[p.SessionID] = struct{}{}
					}
					activeIDs[p.ParticipantID] = struct{}{}
				}
			}
			removedSSRCs = c.levelMeter.retainActive(activeSessions, activeIDs)
		}
	}
	c.levelMu.Unlock()
	if len(removedSSRCs) > 0 {
		c.removeAllDecoderSSRCs(removedSSRCs)
	}

	for i, s := range subs {
		parts := snap.Participants
		if i < len(subs)-1 {
			parts = cloneParticipantViews(snap.Participants)
		}
		s.fn(parts)
	}
	c.emitState()
}

func (c *Call) seedLevelIdentitiesLocked(participants []ParticipantView) {
	if len(participants) == 0 {
		return
	}
	if c.levelLiveIdentities == nil {
		c.levelLiveIdentities = make(map[uint32]struct{ userID, sessionID string }, len(participants))
	}
	for _, p := range participants {
		if _, exists := c.levelLiveIdentities[p.ParticipantID]; !exists {
			c.levelLiveIdentities[p.ParticipantID] = struct{ userID, sessionID string }{
				userID:    p.UserID,
				sessionID: p.SessionID,
			}
			delete(c.levelDepartedIdentities, p.ParticipantID)
		}
	}
}

func (c *Call) updateLevelIdentitiesLocked(participants []ParticipantView) {
	nextLive := make(map[uint32]struct{ userID, sessionID string }, len(participants))
	for _, p := range participants {
		nextLive[p.ParticipantID] = struct{ userID, sessionID string }{
			userID:    p.UserID,
			sessionID: p.SessionID,
		}
		delete(c.levelDepartedIdentities, p.ParticipantID)
	}
	for pid, prev := range c.levelLiveIdentities {
		if _, stillLive := nextLive[pid]; !stillLive {
			if c.levelDepartedIdentities == nil {
				c.levelDepartedIdentities = make(map[uint32]struct {
					userID    string
					sessionID string
					seq       uint64
				})
			}
			c.levelDepartedSeq++
			c.levelDepartedIdentities[pid] = struct {
				userID    string
				sessionID string
				seq       uint64
			}{
				userID:    prev.userID,
				sessionID: prev.sessionID,
				seq:       c.levelDepartedSeq,
			}
		}
	}
	c.levelLiveIdentities = nextLive
	if len(c.levelDepartedIdentities) > 512 {
		type seqEntry struct {
			pid uint32
			seq uint64
		}
		order := make([]seqEntry, 0, len(c.levelDepartedIdentities))
		for pid, entry := range c.levelDepartedIdentities {
			order = append(order, seqEntry{pid: pid, seq: entry.seq})
		}
		slices.SortFunc(order, func(a, b seqEntry) int {
			if a.seq < b.seq {
				return -1
			}
			if a.seq > b.seq {
				return 1
			}
			return 0
		})
		for _, e := range order[:len(order)-512] {
			delete(c.levelDepartedIdentities, e.pid)
		}
	}
}

func (c *Call) handleCustomEvent(ev CustomEvent) {
	c.mu.Lock()
	subs := slices.Clone(c.eventSubs[ev.Name])
	c.mu.Unlock()

	for i, s := range subs {
		data := ev.Data
		if i < len(subs)-1 {
			data = bytes.Clone(ev.Data)
		}
		s.fn(data)
	}
}

func (c *Call) handleRTCP(pkts []rtcp.Packet) {
	if len(pkts) == 0 {
		return
	}
	nowMs := c.nowMs()
	for _, p := range pkts {
		var reports []rtcp.ReceptionReport
		switch msg := p.(type) {
		case *rtcp.ReceiverReport:
			reports = msg.Reports
		case *rtcp.SenderReport:
			reports = msg.Reports
		case *rtcp.TransportLayerNack:
			if msg.MediaSSRC != c.audio.SSRC {
				continue
			}
			uniqueLost := 0
			c.mu.Lock()
			for _, pair := range msg.Nacks {
				pair.Range(func(seq uint16) bool {
					if c.txHistory.MarkNACKed(seq) {
						uniqueLost++
					}
					return true
				})
			}
			if uniqueLost > 0 {
				c.adaptiveRed.OnNACK(uniqueLost, nowMs)
			}
			c.mu.Unlock()
		}
		for _, rb := range reports {
			if rb.SSRC == c.audio.SSRC && rb.FractionLost > 0 {
				c.mu.Lock()
				c.adaptiveRed.OnReceiverReport(rb.FractionLost, nowMs)
				c.mu.Unlock()
			}
		}
	}
	if c.audio.DisableRTX || c.audio.RTXSSRC == 0 {
		return
	}
	const maxRTXPerNack = 16
	rtxCooldownMs := uint64(40)
	if rttMs := time.Duration(c.lastRTTNanos.Load()).Milliseconds(); rttMs > 40 {
		rtxCooldownMs = uint64(rttMs)
	}
	sentRTX := 0
	for _, p := range pkts {
		if sentRTX >= maxRTXPerNack {
			break
		}
		nack, ok := p.(*rtcp.TransportLayerNack)
		if !ok || nack.MediaSSRC != c.audio.SSRC {
			continue
		}
		for _, pair := range nack.Nacks {
			if sentRTX >= maxRTXPerNack {
				break
			}
			pair.Range(func(seq uint16) bool {
				if sentRTX >= maxRTXPerNack {
					return false
				}
				var rtxBuf [quicmedia.MaxRTPDatagram]byte
				c.mu.Lock()
				if !c.published {
					c.mu.Unlock()
					return false
				}
				ts, marker, origPayload, found := c.txHistory.LookupForRTX(seq, nowMs, rtxCooldownMs)
				if !found {
					c.mu.Unlock()
					return true
				}
				rtxSeq := c.rtxSeq
				rtxPkt, packed := quicmedia.PackRTXInto(
					rtxBuf[:0],
					c.audio.RTXPayloadType,
					marker,
					rtxSeq,
					ts,
					c.audio.RTXSSRC,
					seq,
					origPayload,
				)
				if packed {
					c.rtxSeq = rtxSeq + 1
				}
				c.mu.Unlock()
				if packed {
					c.client.SendRTP(rtxPkt)
					sentRTX++
				}
				return true
			})
		}
	}
}

func (c *Call) handleRTP(raw []byte) {
	if _, ok := quicmedia.RTPPayload(raw); !ok {
		return
	}
	marker := raw[1]&0x80 != 0
	pt := raw[1] & 0x7f
	seq := binary.BigEndian.Uint16(raw[2:4])
	ts := binary.BigEndian.Uint32(raw[4:8])
	ssrc := binary.BigEndian.Uint32(raw[8:12])

	mctx, ok := c.client.resolveMediaContext(ssrc, pt)
	if !ok {
		return
	}
	route := mctx.route
	if route.TrackType != piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED && route.TrackType != piccolopb.TrackType_TRACK_TYPE_AUDIO {
		return
	}
	if route.IsRTX {
		primarySSRC, primaryPT, hasPT := mctx.primarySSRC, mctx.primaryPT, mctx.hasPT
		if primarySSRC == 0 {
			return
		}
		if !hasPT {
			primaryPT = quicmedia.DefaultPayloadType
		}
		var unpackedBuf [quicmedia.MaxRTPDatagram]byte
		unpacked, origSeq, ok := quicmedia.UnpackRTXInto(unpackedBuf[:0], raw, primarySSRC, primaryPT)
		if !ok {
			return
		}
		outRoute := route
		outRoute.IsRTX = false
		outRoute.IsRED = false
		outRoute.PayloadType = primaryPT
		mctx.route = outRoute
		c.deliverAudioRTPWithContext(mctx, unpacked, primarySSRC, origSeq, ts, primaryPT, marker, true, false, quicmedia.AudioLevelExt{}, false, false)
		return
	}
	if route.IsRED {
		outerExt, hasOuterExt := c.parseAudioLevelExt(raw)
		primarySSRC, primaryPT, hasPT := mctx.primarySSRC, mctx.primaryPT, mctx.hasPT
		if primarySSRC == 0 {
			primarySSRC = ssrc
		}
		var redScratch [quicmedia.MaxRTPDatagram + 4*quicmedia.MinRTP]byte
		var splitBuf [4][]byte
		split := quicmedia.SplitREDInto(redScratch[:0], splitBuf[:0], raw, primaryPT)
		if len(split) == 0 {
			return
		}
		var redSeqs [4]uint16 // max 3 redundant + 1 primary
		redCount := 0
		primaryIdx := -1
		for i, sp := range split {
			spPayload, ok := quicmedia.RTPPayload(sp)
			if !ok {
				continue
			}
			spMarker := sp[1]&0x80 != 0
			spPT := sp[1] & 0x7f
			if !hasPT && (route.Codec == piccolopb.CodecId_CODEC_ID_OPUS || route.Codec == piccolopb.CodecId_CODEC_ID_UNSPECIFIED) && spPT != 96 && spPT != 111 {
				continue
			}
			spSeq := binary.BigEndian.Uint16(sp[2:4])
			spTS := binary.BigEndian.Uint32(sp[4:8])
			isRec := i < len(split)-1
			if isRec {
				nextTS := binary.BigEndian.Uint32(split[i+1][4:8])
				isOpus := spPT != 0 && spPT != 8 &&
					(route.Codec == piccolopb.CodecId_CODEC_ID_OPUS || route.Codec == piccolopb.CodecId_CODEC_ID_UNSPECIFIED)
				if isOpus {
					redSamples, ok := opusPacketSamples(spPayload)
					if !ok || redSamples > nextTS-spTS {
						continue
					}
				}
			}
			binary.BigEndian.PutUint32(sp[8:12], primarySSRC)
			outRoute := route
			outRoute.IsRTX = false
			outRoute.IsRED = false
			outRoute.PayloadType = spPT
			var blockExt quicmedia.AudioLevelExt
			var hasBlockExt bool
			if !isRec {
				blockExt, hasBlockExt = outerExt, hasOuterExt
			}
			suppressDecode := hasOuterExt && isRec
			spCtx := mctx
			spCtx.route = outRoute
			if c.deliverAudioRTPWithContext(spCtx, sp, primarySSRC, spSeq, spTS, spPT, spMarker, isRec, true, blockExt, hasBlockExt, suppressDecode) && redCount < len(redSeqs) {
				redSeqs[redCount] = spSeq
				if !isRec {
					primaryIdx = redCount
				}
				redCount++
			}
		}
		if c.client.Transport() == "quic" && primarySSRC != 0 && primaryIdx >= 0 {
			sessionID := mctx.sessionID
			var missingBuf [quicmedia.DefaultNackMaxPerBurst]uint16
			var missing []uint16
			c.mu.Lock()
			muted := false
			if sessionID != "" {
				_, muted = c.mutedParticipants[sessionID]
			}
			if !muted {
				nt := c.nackTrackers[primarySSRC]
				if nt == nil && len(c.nackTrackers) < 64 {
					nt = &quicmedia.NackTracker{}
					c.nackTrackers[primarySSRC] = nt
				}
				if nt != nil {
					nt.Record(redSeqs[primaryIdx])
					for i := range redCount {
						if i != primaryIdx {
							nt.MarkReceived(redSeqs[i])
						}
					}
					missing = nt.CollectInto(missingBuf[:0], time.Now())
				}
			}
			c.mu.Unlock()
			if len(missing) > 0 {
				var nackBuf [20 + 4*quicmedia.DefaultNackMaxPerBurst]byte
				if compound := quicmedia.AppendNACKCompound(nackBuf[:0], c.audio.SSRC, primarySSRC, missing); len(compound) > 0 {
					c.client.SendRTCP(compound)
				}
			}
		}
		return
	}
	ext, hasExt := c.parseAudioLevelExt(raw)
	c.deliverAudioRTPWithContext(mctx, raw, ssrc, seq, ts, pt, marker, false, false, ext, hasExt, false)
}

func (c *Call) deliverAudioRTPWithNack(
	route ResolvedMediaRoute,
	raw []byte,
	primarySSRC uint32,
	seq uint16,
	ts uint32,
	pt uint8,
	marker bool,
	isRecovered bool,
	skipNack bool,
	ext quicmedia.AudioLevelExt,
	hasExt bool,
	suppressDecode bool,
) bool {
	mctx := resolvedMediaContext{
		route:     route,
		sessionID: c.client.store.ParticipantSessionID(route.ParticipantID),
	}
	return c.deliverAudioRTPWithContext(mctx, raw, primarySSRC, seq, ts, pt, marker, isRecovered, skipNack, ext, hasExt, suppressDecode)
}

func (c *Call) deliverAudioRTPWithContext(
	mctx resolvedMediaContext,
	raw []byte,
	primarySSRC uint32,
	seq uint16,
	ts uint32,
	pt uint8,
	marker bool,
	isRecovered bool,
	skipNack bool,
	ext quicmedia.AudioLevelExt,
	hasExt bool,
	suppressDecode bool,
) bool {
	route := mctx.route
	sessionID := mctx.sessionID
	var key dedupKey
	if sessionID != "" {
		key = dedupKey{sessionID: sessionID, trackID: route.TrackID}
	} else {
		key = dedupKey{participantID: route.ParticipantID, trackID: route.TrackID}
	}
	rxID := route.ReceiverID
	if rxID == 0 {
		rxID = primarySSRC
		if rxID == 0 {
			rxID = route.TrackID
		}
	}
	isQUIC := c.client.Transport() == "quic"
	var missingBuf [quicmedia.DefaultNackMaxPerBurst]uint16
	var missing []uint16

	c.mu.Lock()
	if sessionID != "" {
		if _, muted := c.mutedParticipants[sessionID]; muted {
			c.mu.Unlock()
			return false
		}
	}
	tr := c.rxTracks[rxID]
	sourceChanged := false
	if tr != nil && tr.packets > 0 {
		if (sessionID != "" && tr.sessionID != "" && tr.sessionID != sessionID) ||
			(tr.participantID != 0 && route.ParticipantID != 0 && tr.participantID != route.ParticipantID) ||
			(tr.ssrc != 0 && primarySSRC != 0 && tr.ssrc != primarySSRC) {
			sourceChanged = true
		}
	}
	restart := sourceChanged
	if tr != nil && tr.packets > 0 && !sourceChanged {
		delta := int16(seq - uint16(tr.maxExtSeq))
		if delta > 3000 || delta < -3000 {
			if tr.hasBadSeq && seq == tr.badSeq {
				restart = true
				tr.hasBadSeq = false
			} else {
				tr.hasBadSeq = true
				tr.badSeq = seq + 1
				c.mu.Unlock()
				return false
			}
		} else {
			tr.hasBadSeq = false
		}
	}
	var d *quicmedia.RTPSeqDedup
	if sessionID != "" {
		pidKey := dedupKey{participantID: route.ParticipantID, trackID: route.TrackID}
		d = c.dedup[key]
		if oldD, ok := c.dedup[pidKey]; ok {
			delete(c.dedup, pidKey)
			if d == nil {
				d = oldD
				c.dedup[key] = d
			}
		}
	} else {
		d = c.dedup[key]
	}
	if d == nil {
		if len(c.dedup) >= maxDedupEntries {
			// Evict one entry when the map is full so churning speakers cannot grow memory without bound.
			for oldKey := range c.dedup {
				delete(c.dedup, oldKey)
				break
			}
		}
		d = &quicmedia.RTPSeqDedup{}
		c.dedup[key] = d
	} else if restart && !sourceChanged {
		*d = quicmedia.RTPSeqDedup{}
	}
	allowed := d.Allow(seq)
	if !allowed {
		c.mu.Unlock()
		if !(skipNack && isRecovered) {
			c.duplicatesDropped.Add(1)
		}
		return true
	}
	if !skipNack && isQUIC && primarySSRC != 0 {
		if restart && !sourceChanged {
			delete(c.nackTrackers, primarySSRC)
		}
		nt := c.nackTrackers[primarySSRC]
		if nt == nil && !isRecovered && len(c.nackTrackers) < 64 {
			nt = &quicmedia.NackTracker{}
			c.nackTrackers[primarySSRC] = nt
		}
		if nt != nil {
			if isRecovered {
				nt.MarkReceived(seq)
			} else {
				missing = nt.RecordInto(missingBuf[:0], seq, time.Now())
			}
		}
	}
	frameSamples := uint32(960)
	if payload, ok := quicmedia.RTPPayload(raw); ok {
		if pt == 0 || pt == 8 || route.Codec == piccolopb.CodecId_CODEC_ID_PCMU || route.Codec == piccolopb.CodecId_CODEC_ID_PCMA {
			frameSamples = uint32(len(payload)) * 6
		} else if s, ok := opusPacketSamples(payload); ok {
			frameSamples = s
		}
	}
	if tr == nil {
		if len(c.rxTracks) >= quicmedia.MaxStatsTracks {
			var oldest *callRxTrack
			for _, candidate := range c.rxTracks {
				if oldest == nil || candidate.lastSeen < oldest.lastSeen {
					oldest = candidate
				}
			}
			delete(c.rxTracks, oldest.trackID)
			tr = oldest
			*tr = callRxTrack{}
		} else {
			tr = &callRxTrack{}
		}
		c.rxTracks[rxID] = tr
	}
	if tr.packets == 0 || restart {
		c.nextSourceEpoch++
		if c.nextSourceEpoch == 0 {
			c.nextSourceEpoch = 1
		}
		*tr = callRxTrack{trackID: rxID, sourceEpoch: c.nextSourceEpoch, ssrc: primarySSRC, baseExtSeq: int64(seq), maxExtSeq: int64(seq)}
		tr.packets++
		tr.playedSamples += uint64(frameSamples)
		if isRecovered {
			tr.recovered++
		}
	} else {
		delta := int16(seq - uint16(tr.maxExtSeq))
		ext := tr.maxExtSeq + int64(delta)
		tr.maxExtSeq = max(tr.maxExtSeq, ext)
		tr.baseExtSeq = min(tr.baseExtSeq, ext)
		tr.packets++
		tr.playedSamples += uint64(frameSamples)
		if isRecovered {
			tr.recovered++
		}
	}
	c.rxOrder++
	tr.lastSeen = c.rxOrder
	if sessionID != "" {
		tr.sessionID = sessionID
	}
	tr.participantID = route.ParticipantID
	var subs []subEntry[func(InboundAudioPacket)]
	if !c.outputMuted {
		subs = c.audioSubs
	}
	c.mu.Unlock()

	if len(missing) > 0 {
		var nackBuf [20 + 4*quicmedia.DefaultNackMaxPerBurst]byte
		if compound := quicmedia.AppendNACKCompound(nackBuf[:0], c.audio.SSRC, primarySSRC, missing); len(compound) > 0 {
			c.client.SendRTCP(compound)
		}
	}

	c.rxPackets.Add(1)
	if c.levelActive.Load() && !suppressDecode {
		gen := c.levelGen.Load()
		if hasExt {
			c.levelMu.Lock()
			var displaced uint32
			if c.levelHandler != nil && !c.levelClosed && c.levelGen.Load() == gen {
				if _, muted := c.levelMutedSessions[sessionID]; sessionID == "" || !muted {
					nowMs := c.nowMs()
					displaced = c.levelMeter.recordExt(route.ParticipantID, route.TrackID, primarySSRC, sessionID, ext.DBov, ext.Voice, nowMs)
				}
			}
			c.levelMu.Unlock()
			if displaced != 0 {
				c.removeDecoderSSRC(displaced)
			}
		} else if c.audio.AudioLevelDecoder != nil {
			if payload, ok := quicmedia.RTPPayload(raw); ok && !opusSilence(payload) {
				c.levelDecMu.Lock()
				c.levelMu.Lock()
				nowMs := c.nowMs()
				skipPCM := c.levelHandler == nil || c.levelClosed || c.levelGen.Load() != gen || c.levelMeter.isUsingExt(route.ParticipantID, route.TrackID, nowMs)
				if !skipPCM && sessionID != "" {
					_, skipPCM = c.levelMutedSessions[sessionID]
				}
				c.levelMu.Unlock()
				if !skipPCM {
					if c.levelDecScratch == nil {
						c.levelDecScratch = make([]float32, 5760)
					}
					n, err := c.audio.AudioLevelDecoder.DecodePCM(primarySSRC, pt, payload, c.levelDecScratch)
					var rms float32
					decodedOK := err == nil && n > 0
					if decodedOK {
						if n > len(c.levelDecScratch) {
							n = len(c.levelDecScratch)
						}
						rms = computePCMRMS(c.levelDecScratch[:n])
					}
					c.levelMu.Lock()
					nowMs = c.nowMs()
					var removeSSRC uint32
					stale := c.levelHandler == nil || c.levelClosed || c.levelGen.Load() != gen
					if !stale && sessionID != "" {
						_, stale = c.levelMutedSessions[sessionID]
					}
					if !decodedOK {
						if stale || !c.levelMeter.tracksSSRC(route.ParticipantID, route.TrackID, primarySSRC) {
							removeSSRC = primarySSRC
						}
					} else if stale {
						removeSSRC = primarySSRC
					} else if c.levelMeter.isUsingExt(route.ParticipantID, route.TrackID, nowMs) {
						if !c.levelMeter.tracksSSRC(route.ParticipantID, route.TrackID, primarySSRC) {
							removeSSRC = primarySSRC
						}
					} else {
						removeSSRC = c.levelMeter.recordRMS(route.ParticipantID, route.TrackID, primarySSRC, sessionID, rms, false, nowMs)
					}
					if removeSSRC != 0 && !c.levelClosed && c.levelHandler != nil && c.levelMeter.hasSSRC(removeSSRC) {
						removeSSRC = 0
					}
					c.levelMu.Unlock()
					if removeSSRC != 0 {
						c.audio.AudioLevelDecoder.RemoveSSRC(removeSSRC)
					}
				}
				c.levelDecMu.Unlock()
			}
		}
	}
	if len(subs) == 0 {
		return true
	}
	var part *ParticipantView
	if mctx.fromDraining {
		if p, hasP := mctx.draining.participant(route.ParticipantID); hasP {
			part = &p
		}
	} else if p, hasP := c.client.store.Participant(route.ParticipantID); hasP {
		part = &p
	}
	rawCopy := bytes.Clone(raw)
	payloadCopy, _ := quicmedia.RTPPayload(rawCopy)
	for i, s := range subs {
		pktRaw := rawCopy
		pktPayload := payloadCopy
		pktPart := part
		if i > 0 {
			pktRaw = bytes.Clone(raw)
			pktPayload, _ = quicmedia.RTPPayload(pktRaw)
			if part != nil {
				cp := cloneParticipantView(*part)
				pktPart = &cp
			}
		}
		s.fn(InboundAudioPacket{
			Route:       route,
			Participant: pktPart,
			SSRC:        primarySSRC,
			Seq:         seq,
			Timestamp:   ts,
			PayloadType: pt,
			Marker:      marker,
			Payload:     pktPayload,
			Raw:         pktRaw,
		})
	}
	return true
}

type callListener struct {
	call *Call
}

func (l callListener) OnAttached(info AttachedInfo) {
	l.call.handleAttached(info)
}

func (l callListener) OnStateChanged(snap CallSnapshot) {
	l.call.handleStateChanged(snap)
}

func (l callListener) OnSessionUpdate(upd *piccolopb.SessionUpdate) {
	l.call.handleSessionUpdate(upd)
}

func (l callListener) OnConnectionStateChanged(_, _ ClientState) {
	l.call.emitState()
}

func (l callListener) OnClosed(piccolopb.CloseCode) {
	l.call.handleClosed()
}

func (l callListener) OnCustomEvent(ev CustomEvent) {
	l.call.handleCustomEvent(ev)
}

type callMediaSink struct {
	call *Call
}

func (s callMediaSink) OnRTP(pkt []byte) {
	s.call.handleRTP(pkt)
}

func (s callMediaSink) OnRTCP(pkts []rtcp.Packet) {
	s.call.handleRTCP(pkts)
}

func (s callMediaSink) OnStats(snap quicmedia.StatsSnapshot) {
	if snap.RTT <= 0 {
		return
	}
	prev := time.Duration(s.call.lastRTTNanos.Swap(snap.RTT.Nanoseconds()))
	conn := s.call.client.State()
	if classifyQuality(conn, prev) != classifyQuality(conn, snap.RTT) {
		s.call.emitState()
	}
}

func cloneParticipantViews(in []ParticipantView) []ParticipantView {
	if len(in) == 0 {
		return nil
	}
	out := make([]ParticipantView, len(in))
	for i, p := range in {
		out[i] = cloneParticipantView(p)
	}
	return out
}

func cloneCallStateView(s CallState) CallState {
	s.Participants = cloneParticipantViews(s.Participants)
	if s.Grants != nil {
		s.Grants = proto.Clone(s.Grants).(*piccolopb.CallGrants)
	}
	s.Audio.MutedParticipants = slices.Clone(s.Audio.MutedParticipants)
	return s
}

func encodeEventPayload(payload any) ([]byte, error) {
	switch v := payload.(type) {
	case nil:
		return nil, nil
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	default:
		return json.Marshal(v)
	}
}

func randomDistinctSSRC(exclude uint32) uint32 {
	var b [4]byte
	for {
		rand.Read(b[:])
		if v := binary.BigEndian.Uint32(b[:]); v != 0 && v != exclude {
			return v
		}
	}
}

func (c *Call) nowMs() uint64 {
	if c.monoStart.IsZero() {
		return uint64(time.Now().UnixMilli())
	}
	return uint64(time.Since(c.monoStart).Milliseconds())
}

func opusSilence(payload []byte) bool {
	return len(payload) <= 2 ||
		(len(payload) == 3 && payload[0] == 0xf8 && payload[1] == 0xff && payload[2] == 0xfe)
}

func opusPacketSamples(pkt []byte) (uint32, bool) {
	const maxOpusPacketSamples = 5760
	if len(pkt) == 0 {
		return 0, false
	}
	toc := pkt[0]
	config := toc >> 3
	var frameSamples uint32
	switch {
	case config < 12:
		switch config & 3 {
		case 0:
			frameSamples = 480
		case 1:
			frameSamples = 960
		case 2:
			frameSamples = 1920
		default:
			frameSamples = 2880
		}
	case config < 16:
		if config&1 == 0 {
			frameSamples = 480
		} else {
			frameSamples = 960
		}
	default:
		switch config & 3 {
		case 0:
			frameSamples = 120
		case 1:
			frameSamples = 240
		case 2:
			frameSamples = 480
		default:
			frameSamples = 960
		}
	}
	var frames uint32
	switch toc & 3 {
	case 0:
		frames = 1
	case 1, 2:
		frames = 2
	default:
		if len(pkt) < 2 {
			return 0, false
		}
		frames = uint32(pkt[1] & 0x3f)
		if frames == 0 {
			return 0, false
		}
	}
	total := frameSamples * frames
	if total == 0 || total > maxOpusPacketSamples || total%120 != 0 {
		return 0, false
	}
	return total, true
}

func classifyQuality(state ClientState, rtt time.Duration) ConnectionQuality {
	if state == StateReconnecting || state == StateHandover {
		return QualityPoor
	}
	if state != StateAttached || rtt <= 0 {
		return QualityUnknown
	}
	switch {
	case rtt <= 100*time.Millisecond:
		return QualityExcellent
	case rtt <= 250*time.Millisecond:
		return QualityGood
	case rtt <= 500*time.Millisecond:
		return QualityFair
	default:
		return QualityPoor
	}
}
