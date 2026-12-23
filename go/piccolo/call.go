package piccolo

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/pion/rtcp"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

const (
	defaultAudioTrackID      uint32 = 1
	defaultAudioClockRate    uint32 = 48000
	defaultAudioChannels     uint32 = 1
	defaultOpusFrameSamples  uint32 = 960
	defaultCallStatsInterval        = time.Second
)

// CallAudioConfig configures optional outbound Opus audio publishing on Call.
type CallAudioConfig struct {
	Publish     bool
	TrackID     uint32 // default 1
	SSRC        uint32 // random non-zero via crypto/rand if 0
	PayloadType uint8  // default quicmedia.DefaultPayloadType (96)
	ClockRate   uint32 // default 48000
	Channels    uint32 // default 1
	DTX         bool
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

type dedupKey struct {
	sessionID     string
	participantID uint32
	trackID       uint32
}

type audioSub struct {
	id uint64
	fn func(InboundAudioPacket)
}

type partSub struct {
	id uint64
	fn func([]ParticipantView)
}

type eventSub struct {
	id uint64
	fn func([]byte)
}

// Call wraps Client with ergonomic Opus publishing/muting, routed & deduplicated
// inbound audio delivery, JSON/binary custom events, participant callbacks, and
// periodic/final QST1 reporting. All methods are safe for concurrent use and
// never hold internal locks while invoking user callbacks.
type Call struct {
	client        *Client
	audio         CallAudioConfig
	statsInterval time.Duration

	mu        sync.Mutex
	published bool
	muted     bool
	rtpSeq    uint16
	rtpTS     uint32
	dedup     map[dedupKey]*quicmedia.RTPSeqDedup

	nextSubID uint64
	audioSubs []audioSub
	partSubs  []partSub
	eventSubs map[string][]eventSub

	statsStarted bool
	statsStop    chan struct{}
	statsDone    chan struct{}
	left         bool
	leaveDone    chan struct{}

	rxPackets         atomic.Uint64
	duplicatesDropped atomic.Uint64
	uplinkDrops       atomic.Uint32
	statsSeq          atomic.Uint64
	lastRTTNanos      atomic.Int64
}

// NewCall constructs a Call in StateIdle. Call Join to connect.
func NewCall(cfg CallConfig) *Call {
	audio := cfg.Audio
	if audio.TrackID == 0 {
		audio.TrackID = defaultAudioTrackID
	}
	if audio.SSRC == 0 {
		audio.SSRC = randomNonZeroSSRC()
	}
	if audio.PayloadType == 0 {
		audio.PayloadType = quicmedia.DefaultPayloadType
	}
	if audio.ClockRate == 0 {
		audio.ClockRate = defaultAudioClockRate
	}
	if audio.Channels == 0 {
		audio.Channels = defaultAudioChannels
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

	c := &Call{
		audio:         audio,
		statsInterval: statsInterval,
		dedup:         make(map[dedupKey]*quicmedia.RTPSeqDedup),
		eventSubs:     make(map[string][]eventSub),
	}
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

// Join attaches to the call, publishes the configured Opus track if
// Audio.Publish is true, and starts the periodic QST1 loop if enabled.
// If publishing fails, Join leaves cleanly and returns the publish error.
func (c *Call) Join(ctx context.Context) error {
	if err := c.client.Join(ctx); err != nil {
		return err
	}
	if c.audio.Publish {
		c.mu.Lock()
		muted := c.muted
		c.mu.Unlock()
		if err := c.client.Publish(ctx, []*piccolopb.Track{c.audioTrack(muted)}); err != nil {
			_ = c.client.Leave(ctx, nil)
			return err
		}
		c.mu.Lock()
		c.published = true
		c.mu.Unlock()
	}
	c.startStatsLoop()
	return nil
}

// Leave idempotently stops the periodic QST1 loop, sends a final QST1 report
// with Final=true when media is active, and leaves the call.
func (c *Call) Leave(ctx context.Context) error {
	c.mu.Lock()
	if c.left {
		done := c.leaveDone
		c.mu.Unlock()
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	c.left = true
	done := make(chan struct{})
	c.leaveDone = done
	stopCh := c.statsStop
	statsDone := c.statsDone
	c.statsStop = nil
	c.statsDone = nil
	c.mu.Unlock()

	defer close(done)
	if stopCh != nil {
		close(stopCh)
		<-statsDone
	}
	final := c.buildStatsReport(true)
	return c.client.Leave(ctx, &final)
}

// SetMuted updates the local mute state and republishes the audio track's muted
// flag if an audio track has been published.
func (c *Call) SetMuted(ctx context.Context, muted bool) error {
	c.mu.Lock()
	c.muted = muted
	pub := c.published
	c.mu.Unlock()
	if !pub {
		return nil
	}
	return c.client.Publish(ctx, []*piccolopb.Track{c.audioTrack(muted)})
}

// Muted reports whether the local audio track is muted.
func (c *Call) Muted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.muted
}

// WriteOpus RTP-packetizes opusPayload with an incrementing sequence number and
// timestamp and sends it on FlowRTP. durationSamples defaults to 960 when 0.
// Returns false when empty, muted, not published, or dropped by the transport.
func (c *Call) WriteOpus(opusPayload []byte, durationSamples uint32) bool {
	if len(opusPayload) == 0 {
		return false
	}
	if durationSamples == 0 {
		durationSamples = defaultOpusFrameSamples
	}
	c.mu.Lock()
	if !c.published || c.muted {
		c.mu.Unlock()
		return false
	}
	seq := c.rtpSeq
	ts := c.rtpTS
	c.rtpSeq = seq + 1
	c.rtpTS = ts + durationSamples
	c.mu.Unlock()

	pkt := make([]byte, quicmedia.MinRTP+len(opusPayload))
	pkt[0] = 0x80
	pkt[1] = c.audio.PayloadType & 0x7f
	binary.BigEndian.PutUint16(pkt[2:4], seq)
	binary.BigEndian.PutUint32(pkt[4:8], ts)
	binary.BigEndian.PutUint32(pkt[8:12], c.audio.SSRC)
	copy(pkt[quicmedia.MinRTP:], opusPayload)

	if !c.client.SendRTP(pkt) {
		c.uplinkDrops.Add(1)
		return false
	}
	return true
}

// OnAudio registers a callback for parsed, routed, deduplicated inbound RTP
// audio packets. Returns an idempotent unsubscribe function.
func (c *Call) OnAudio(fn func(InboundAudioPacket)) (unsubscribe func()) {
	if fn == nil {
		return func() {}
	}
	c.mu.Lock()
	c.nextSubID++
	id := c.nextSubID
	c.audioSubs = append(c.audioSubs, audioSub{id: id, fn: fn})
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		for i, s := range c.audioSubs {
			if s.id == id {
				c.audioSubs = slices.Delete(c.audioSubs, i, i+1)
				break
			}
		}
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
	c.eventSubs[name] = append(c.eventSubs[name], eventSub{id: id, fn: fn})
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		subs := c.eventSubs[name]
		for i, s := range subs {
			if s.id == id {
				subs = slices.Delete(subs, i, i+1)
				if len(subs) == 0 {
					delete(c.eventSubs, name)
				} else {
					c.eventSubs[name] = subs
				}
				break
			}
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
	c.mu.Lock()
	c.nextSubID++
	id := c.nextSubID
	c.partSubs = append(c.partSubs, partSub{id: id, fn: fn})
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		for i, s := range c.partSubs {
			if s.id == id {
				c.partSubs = slices.Delete(c.partSubs, i, i+1)
				break
			}
		}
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

func (c *Call) audioTrack(muted bool) *piccolopb.Track {
	return &piccolopb.Track{
		TrackId:   c.audio.TrackID,
		TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
		Muted:     muted,
		Encodings: []*piccolopb.Encoding{{
			Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
			PayloadType: uint32(c.audio.PayloadType),
			ClockRate:   c.audio.ClockRate,
			Channels:    c.audio.Channels,
			Dtx:         c.audio.DTX,
		}},
		Layers: []*piccolopb.Layer{{Ssrc: c.audio.SSRC}},
	}
}

func (c *Call) startStatsLoop() {
	if c.statsInterval <= 0 {
		return
	}
	c.mu.Lock()
	if c.left || c.statsStarted {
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
	return quicmedia.StatsReport{
		Seq:         c.statsSeq.Add(1),
		Final:       final,
		UplinkDrops: c.uplinkDrops.Load(),
	}
}

func (c *Call) handleStateChanged(snap CallSnapshot) {
	c.mu.Lock()
	if len(c.dedup) > 0 {
		activeSessions := make(map[string]struct{}, len(snap.Participants))
		activeIDs := make(map[uint32]struct{}, len(snap.Participants))
		for _, p := range snap.Participants {
			if p.SessionID != "" {
				activeSessions[p.SessionID] = struct{}{}
			}
			activeIDs[p.ParticipantID] = struct{}{}
		}
		for k := range c.dedup {
			if k.sessionID != "" {
				if _, ok := activeSessions[k.sessionID]; !ok {
					delete(c.dedup, k)
				}
			} else if _, ok := activeIDs[k.participantID]; !ok {
				delete(c.dedup, k)
			}
		}
	}
	subs := slices.Clone(c.partSubs)
	c.mu.Unlock()

	if len(subs) == 0 {
		return
	}
	for _, s := range subs {
		s.fn(slices.Clone(snap.Participants))
	}
}

func (c *Call) handleCustomEvent(ev CustomEvent) {
	c.mu.Lock()
	subs := slices.Clone(c.eventSubs[ev.Name])
	c.mu.Unlock()

	for i, s := range subs {
		data := ev.Data
		if i > 0 {
			data = bytes.Clone(ev.Data)
		}
		s.fn(data)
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

	route, ok := c.client.ResolveSSRCMedia(ssrc, pt)
	if !ok {
		return
	}
	var part *ParticipantView
	var key dedupKey
	if p, hasP := c.client.store.Participant(route.ParticipantID); hasP {
		part = &p
		if p.SessionID != "" {
			key = dedupKey{sessionID: p.SessionID, trackID: route.TrackID}
		} else {
			key = dedupKey{participantID: route.ParticipantID, trackID: route.TrackID}
		}
	} else {
		key = dedupKey{participantID: route.ParticipantID, trackID: route.TrackID}
	}

	c.mu.Lock()
	d := c.dedup[key]
	if d == nil {
		d = &quicmedia.RTPSeqDedup{}
		c.dedup[key] = d
	}
	allowed := d.Allow(seq)
	var subs []audioSub
	if allowed && len(c.audioSubs) > 0 {
		subs = slices.Clone(c.audioSubs)
	}
	c.mu.Unlock()

	if !allowed {
		c.duplicatesDropped.Add(1)
		return
	}
	c.rxPackets.Add(1)
	if len(subs) == 0 {
		return
	}
	rawCopy := bytes.Clone(raw)
	payloadCopy, _ := quicmedia.RTPPayload(rawCopy)
	pkt := InboundAudioPacket{
		Route:       route,
		Participant: part,
		SSRC:        ssrc,
		Seq:         seq,
		Timestamp:   ts,
		PayloadType: pt,
		Marker:      marker,
		Payload:     payloadCopy,
		Raw:         rawCopy,
	}
	for _, s := range subs {
		s.fn(pkt)
	}
}

type callListener struct {
	NopListener
	call *Call
}

func (l callListener) OnStateChanged(snap CallSnapshot) {
	l.call.handleStateChanged(snap)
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

func (callMediaSink) OnRTCP([]rtcp.Packet) {}

func (s callMediaSink) OnStats(snap quicmedia.StatsSnapshot) {
	if snap.RTT > 0 {
		s.call.lastRTTNanos.Store(snap.RTT.Nanoseconds())
	}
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

func randomNonZeroSSRC() uint32 {
	var b [4]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			return 1
		}
		if v := binary.BigEndian.Uint32(b[:]); v != 0 {
			return v
		}
	}
}

func classifyQuality(state ClientState, rtt time.Duration) ConnectionQuality {
	if (state != StateAttached && state != StateHandover) || rtt <= 0 {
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
