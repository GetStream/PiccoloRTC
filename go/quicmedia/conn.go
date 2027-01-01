package quicmedia

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
)

const (
	outQueueCap         = 64
	ephemQueueCap       = 32
	statsRefillInterval = time.Second
	statsBurst          = 4
	maxQueuedRTPAge     = 250 * time.Millisecond
	rtcpRatePerSec      = 50
	rtcpBurst           = 100
	rtcpRefillStep      = time.Second / rtcpRatePerSec
	// RFC 9000 MinInitialPacketSize (1200) minus 1B header, 20B max CID, 16B AEAD tag.
	defaultMinDatagramSize = 1163
)

type ephemRing struct {
	slots [ephemQueueCap][]byte
	head  int
	count int
}

func (r *ephemRing) push(frame []byte) {
	var idx int
	if r.count == ephemQueueCap {
		idx = r.head
		r.head = (r.head + 1) % ephemQueueCap
	} else {
		idx = (r.head + r.count) % ephemQueueCap
		r.count++
	}
	r.slots[idx] = append(r.slots[idx][:0], frame...)
}

func (r *ephemRing) pop(dst []byte) ([]byte, bool) {
	if r.count == 0 {
		return dst[:0], false
	}
	idx := r.head
	r.head = (r.head + 1) % ephemQueueCap
	r.count--
	return append(dst[:0], r.slots[idx]...), true
}

func (r *ephemRing) reset() {
	r.head = 0
	r.count = 0
}

var dgramPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 1+MaxRTPDatagram)
		return &b
	},
}

type connCtxKey struct{}

// WithConn attaches c to ctx so signaling backends can bind media to the same QUIC connection.
func WithConn(ctx context.Context, c *Conn) context.Context {
	return context.WithValue(ctx, connCtxKey{}, c)
}

// ConnFromContext extracts a *Conn attached via WithConn (nil when absent).
func ConnFromContext(ctx context.Context) *Conn {
	c, _ := ctx.Value(connCtxKey{}).(*Conn)
	return c
}

// StatsSnapshot pairs a validated QST1 report with native QUIC RTT and the
// connection's generation number.
type StatsSnapshot struct {
	Report        StatsReport
	RTT           time.Duration
	AttachmentGen uint32
}

// Sink receives validated inbound datagram RTP, RTCP, and QST1 stats from a Conn.
// Codec and SSRC routing live in the consumer (not in quicmedia).
type Sink interface {
	OnRTP(pkt []byte)
	OnRTCP(pkts []rtcp.Packet)
	OnStats(snap StatsSnapshot)
}

// EphemeralSink is an optional Sink capability for receiving unreliable,
// drop-oldest FlowEphemeral (flow 3) datagrams (e.g., unreliable CustomEvent).
type EphemeralSink interface {
	OnEphemeral(frame []byte)
}

// DatagramConn is the minimal datagram-capable QUIC or WebTransport session
// interface required by Conn and FlowDatagramSender.
//
// Implementations must copy outbound bytes synchronously inside SendDatagram
// (callers reuse the slice immediately on return) and must return promptly
// when Context() is canceled so Conn.Stop/Wait cannot deadlock.
type DatagramConn interface {
	Context() context.Context
	RemoteAddr() net.Addr
	SendDatagram([]byte) error
	ReceiveDatagram(context.Context) ([]byte, error)
	SupportsDatagrams() bool
	ConnectionStats() quic.ConnectionStats
}

type quicDatagramConn struct {
	*quic.Conn
}

func (q quicDatagramConn) SupportsDatagrams() bool {
	return q.Conn != nil && q.ConnectionState().SupportsDatagrams.Remote
}

// FlowDatagramSender sends raw payloads prefixed with a fixed flow ID on a QUIC
// or WebTransport session using a bounded, non-blocking, drop-oldest ring buffer
// so callers never stall when the send queue fills while bursts of distinct events
// are preserved in FIFO order.
type FlowDatagramSender struct {
	conn DatagramConn
	flow uint64
	ctx  context.Context

	once        sync.Once
	notify      chan struct{}
	mu          sync.Mutex
	queue       ephemRing
	maxDatagram atomic.Int64
}

func (s *FlowDatagramSender) recordDatagramErr(err error) {
	if err == nil {
		return
	}
	var tooLarge *quic.DatagramTooLargeError
	if errors.As(err, &tooLarge) && tooLarge.MaxDatagramPayloadSize > 0 {
		s.maxDatagram.Store(tooLarge.MaxDatagramPayloadSize)
	}
}

func (s *FlowDatagramSender) maxPayloadSize() int {
	if s == nil || s.conn == nil || !s.conn.SupportsDatagrams() {
		return 0
	}
	maxDgram := defaultMinDatagramSize
	if v := s.maxDatagram.Load(); v > 0 {
		maxDgram = int(v)
	}
	if maxDgram <= 1 {
		return 0
	}
	return min(MaxRTPDatagram, maxDgram-1)
}

// NewFlowDatagramSender creates a FlowDatagramSender bound to conn and flow.
func NewFlowDatagramSender(conn *quic.Conn, flow uint64) *FlowDatagramSender {
	if conn == nil {
		return nil
	}
	return NewFlowSessionDatagramSender(quicDatagramConn{conn}, flow)
}

// NewFlowSessionDatagramSender creates a FlowDatagramSender bound to dc and flow.
func NewFlowSessionDatagramSender(dc DatagramConn, flow uint64) *FlowDatagramSender {
	if dc == nil || dc.Context() == nil {
		return nil
	}
	return &FlowDatagramSender{conn: dc, flow: flow, ctx: dc.Context()}
}

// RemoteAddr returns the peer address of the underlying QUIC connection.
func (s *FlowDatagramSender) RemoteAddr() net.Addr {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.RemoteAddr()
}

func (s *FlowDatagramSender) start() {
	s.once.Do(func() {
		s.notify = make(chan struct{}, 1)
		go s.pump()
	})
}

func (s *FlowDatagramSender) pump() {
	ctx := s.ctx
	var local []byte
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.notify:
		}
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			s.mu.Lock()
			var ok bool
			local, ok = s.queue.pop(local)
			s.mu.Unlock()
			if !ok {
				break
			}
			bp := dgramPool.Get().(*[]byte)
			d := AppendFlowDatagram((*bp)[:0], s.flow, local)
			s.recordDatagramErr(s.conn.SendDatagram(d))
			*bp = d[:0]
			dgramPool.Put(bp)
		}
	}
}

// SendDatagram queues one unreliable flow-prefixed datagram without blocking,
// dropping the oldest queued frame when the bounded ring is full. Frames must be
// 1..=MaxRTPDatagram bytes so ring slots stay bounded and reusable.
func (s *FlowDatagramSender) SendDatagram(frame []byte) error {
	if s == nil || s.conn == nil || s.ctx == nil {
		return context.Canceled
	}
	if s.flow > maxFlowID {
		return ErrInvalidFlow
	}
	if len(frame) == 0 {
		return ErrTruncated
	}
	if len(frame) > MaxRTPDatagram {
		return ErrTooLong
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if maxSize := s.maxPayloadSize(); maxSize == 0 || len(frame) > maxSize {
		return ErrTooLong
	}
	s.start()
	s.mu.Lock()
	s.queue.push(frame)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return nil
}

type tokenBucket struct {
	tokens     int
	lastRefill time.Time
}

func (b *tokenBucket) take(now time.Time, burst int, step time.Duration) bool {
	if now.After(b.lastRefill) {
		elapsed := now.Sub(b.lastRefill)
		if elapsed >= time.Duration(burst)*step {
			b.tokens = burst
			b.lastRefill = now
		} else if add := int(elapsed / step); add > 0 {
			b.tokens = min(burst, b.tokens+add)
			if b.tokens == burst {
				b.lastRefill = now
			} else {
				b.lastRefill = b.lastRefill.Add(time.Duration(add) * step)
			}
		}
	}
	if b.tokens <= 0 {
		return false
	}
	b.tokens--
	return true
}

// statsGate is the pure deterministic QST1 admission state machine:
// monotonic seq per attachment, burst 4 / 1/s remainder-preserving refill,
// and at most one FINAL bypass per connection.
type statsGate struct {
	tokenBucket
	lastSeq   uint64
	finalSeen bool
}

func newStatsGate(now time.Time) statsGate {
	return statsGate{tokenBucket: tokenBucket{tokens: statsBurst, lastRefill: now}}
}

func (g *statsGate) resetSeq() {
	g.lastSeq = 0
}

func (g *statsGate) allow(seq uint64, final bool, now time.Time) bool {
	if seq <= g.lastSeq {
		return false
	}
	if (!final || g.finalSeen) && !g.take(now, statsBurst, statsRefillInterval) {
		return false
	}
	if final {
		g.finalSeen = true
	}
	g.lastSeq = seq
	return true
}

type rtcpGate struct {
	tokenBucket
}

func newRTCPGate(now time.Time) rtcpGate {
	return rtcpGate{tokenBucket: tokenBucket{tokens: rtcpBurst, lastRefill: now}}
}

func (g *rtcpGate) allow(now time.Time) bool {
	return g.take(now, rtcpBurst, rtcpRefillStep)
}

// Conn multiplexes datagram-only FlowRTP (0), FlowRTCP (1), FlowStats (2), and
// FlowEphemeral (3) over one shared *quic.Conn without touching signaling stream 0,
// or over a single reliable TCP/WSS tunnel via NewTunnelConn.
type Conn struct {
	qc          DatagramConn
	tunnelSend  func(frame []byte) bool
	ctx         context.Context
	cancel      context.CancelFunc
	outMu       sync.Mutex
	statsMu     sync.Mutex
	slots       [outQueueCap][1 + MaxRTPDatagram]byte
	lens        [outQueueCap]int
	flows       [outQueueCap]uint64
	enqueuedAt  [outQueueCap]time.Time
	outHead     int
	outCount    int
	outNotify   chan struct{}
	doneCh      chan struct{}
	once        sync.Once
	wg          sync.WaitGroup
	maxDatagram atomic.Int64
	readGID     atomic.Uint64
	ephemGID    atomic.Uint64

	sinkOnce  sync.Once
	sinkBound chan struct{} // closed by the first non-nil SetSink

	mu          sync.Mutex
	sink        Sink
	gen         uint32
	stats       statsGate
	rtcp        rtcpGate
	ephemNotify chan struct{}
	ephemQueue  ephemRing
	ephemTx     *FlowDatagramSender
}

// NewTunnelConn creates a Conn operating over a reliable byte/message tunnel
// instead of a *quic.Conn. send receives a flow-prefixed frame that is reused
// after send returns, so send must copy it before returning and must not block.
// Inbound frames are fed synchronously via HandleDatagram (no background loops).
func NewTunnelConn(ctx context.Context, send func(frame []byte) bool) *Conn {
	if ctx == nil {
		ctx = context.Background()
	}
	now := time.Now()
	tCtx, cancel := context.WithCancel(ctx)
	return &Conn{
		tunnelSend: send,
		ctx:        tCtx,
		cancel:     cancel,
		doneCh:     make(chan struct{}),
		stats:      newStatsGate(now),
		rtcp:       newRTCPGate(now),
	}
}

// NewConn starts inbound and outbound datagram loops on qc. Close stops the
// loops without closing qc.
func NewConn(qc *quic.Conn) *Conn {
	if qc == nil {
		return nil
	}
	return NewSessionConn(quicDatagramConn{qc})
}

// NewSessionConn starts inbound and outbound datagram loops on dc. Close stops
// the loops without closing dc.
func NewSessionConn(dc DatagramConn) *Conn {
	if dc == nil || dc.Context() == nil {
		return nil
	}
	ctx, cancel := context.WithCancel(dc.Context())
	now := time.Now()
	c := &Conn{
		qc:          dc,
		ctx:         ctx,
		cancel:      cancel,
		outNotify:   make(chan struct{}, 1),
		doneCh:      make(chan struct{}),
		sinkBound:   make(chan struct{}),
		stats:       newStatsGate(now),
		rtcp:        newRTCPGate(now),
		ephemNotify: make(chan struct{}, 1),
		ephemTx:     &FlowDatagramSender{conn: dc, flow: FlowEphemeral, ctx: ctx},
	}
	c.wg.Add(3)
	go c.readLoop()
	go c.writeLoop()
	go c.ephemLoop()
	return c
}

// EphemeralSender returns a FlowEphemeral (flow 3) datagram sender suitable for
// passing to piccolo.NewQUICStreamConn.
func (c *Conn) EphemeralSender() *FlowDatagramSender {
	return c.ephemTx
}

// RemoteAddr returns the peer address of the underlying QUIC connection, or nil in tunnel mode.
func (c *Conn) RemoteAddr() net.Addr {
	if c == nil || c.qc == nil {
		return nil
	}
	return c.qc.RemoteAddr()
}

// Stats returns the underlying QUIC connection stats, or a zero value in tunnel mode.
func (c *Conn) Stats() quic.ConnectionStats {
	if c == nil || c.qc == nil {
		return quic.ConnectionStats{}
	}
	return c.qc.ConnectionStats()
}

// MaxDatagramSize returns the maximum QUIC datagram payload size currently
// permitted by the underlying connection (MaxRTPDatagram in tunnel mode),
// or 0 when datagrams are unavailable.
func (c *Conn) MaxDatagramSize() int {
	if c == nil {
		return 0
	}
	if c.tunnelSend != nil {
		return MaxRTPDatagram
	}
	if c.qc == nil || !c.qc.SupportsDatagrams() {
		return 0
	}
	if v := c.maxDatagram.Load(); v > 0 {
		return int(v)
	}
	return defaultMinDatagramSize
}

func (c *Conn) recordDatagramErr(err error) {
	if err == nil {
		return
	}
	var tooLarge *quic.DatagramTooLargeError
	if errors.As(err, &tooLarge) && tooLarge.MaxDatagramPayloadSize > 0 {
		c.maxDatagram.Store(tooLarge.MaxDatagramPayloadSize)
	}
}

// SetSink binds or replaces the inbound consumer and resets per-attachment stats seq
// while preserving the per-connection token bucket and single FINAL bypass budget.
// QUIC datagrams received before the first sink is bound are delivered to it.
func (c *Conn) SetSink(s Sink, gen uint32) {
	c.mu.Lock()
	c.sink = s
	c.gen = gen
	c.ephemQueue.reset()
	c.stats.resetSeq()
	c.mu.Unlock()
	if s != nil && c.sinkBound != nil {
		c.sinkOnce.Do(func() { close(c.sinkBound) })
	}
}

// MaxRTPSize returns the maximum outbound RTP packet size currently permitted
// on this connection (MaxRTPDatagram in tunnel mode, 0 if datagrams are
// unavailable, or min(MaxRTPDatagram, MaxDatagramSize()-1) in QUIC mode to
// account for the 1-byte FlowRTP prefix).
func (c *Conn) MaxRTPSize() int {
	if c == nil {
		return 0
	}
	if c.tunnelSend != nil {
		return MaxRTPDatagram
	}
	maxDgram := c.MaxDatagramSize()
	if maxDgram <= 1 {
		return 0
	}
	return min(MaxRTPDatagram, maxDgram-1)
}

// SendRTP queues one outbound RTP packet on FlowRTP without blocking.
func (c *Conn) SendRTP(pkt []byte) bool {
	maxRTP := c.MaxRTPSize()
	if len(pkt) <= MinRTP || maxRTP == 0 || len(pkt) > maxRTP {
		return false
	}
	return c.enqueue(FlowRTP, pkt)
}

// SendRTCP queues one outbound compound RTCP packet on FlowRTCP without blocking.
func (c *Conn) SendRTCP(pkt []byte) bool {
	maxSize := c.MaxRTPSize()
	if len(pkt) == 0 || maxSize == 0 || len(pkt) > maxSize {
		return false
	}
	return c.enqueue(FlowRTCP, pkt)
}

// SendEphemeral queues one outbound FlowEphemeral (flow 3) frame without blocking,
// dropping when the bounded queue is full. Works in both QUIC and tunnel mode.
func (c *Conn) SendEphemeral(frame []byte) bool {
	maxSize := c.MaxRTPSize()
	if len(frame) == 0 || maxSize == 0 || len(frame) > maxSize {
		return false
	}
	return c.enqueue(FlowEphemeral, frame)
}

// SendDatagram sends one unreliable FlowEphemeral (flow 3) frame without blocking,
// returning ErrQueueFull when the outbound queue is full. Works in both QUIC and tunnel mode.
func (c *Conn) SendDatagram(frame []byte) error {
	select {
	case <-c.doneCh:
		return context.Canceled
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
	}
	if len(frame) == 0 {
		return ErrTruncated
	}
	maxSize := c.MaxRTPSize()
	if maxSize == 0 || len(frame) > MaxRTPDatagram || len(frame) > maxSize {
		return ErrTooLong
	}
	if !c.SendEphemeral(frame) {
		return c.enqueueError()
	}
	return nil
}

func (c *Conn) enqueueError() error {
	select {
	case <-c.doneCh:
		return context.Canceled
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
		return ErrQueueFull
	}
}

// ErrQueueFull is returned by Conn.SendDatagram, and by SendStats in tunnel mode,
// when the outbound media queue is full.
var ErrQueueFull = errors.New("quicmedia: send queue full")

// SendStats encodes r as a QST1 frame. Periodic reports (!r.Final) use the
// bounded non-blocking media queue so Leave can never block behind a saturated
// quic-go datagram queue; final reports use a direct send for strict delivery.
// In tunnel mode it always routes through the bounded non-blocking tunnel callback.
func (c *Conn) SendStats(r StatsReport) error {
	select {
	case <-c.doneCh:
		return context.Canceled
	case <-c.ctx.Done():
		return c.ctx.Err()
	default:
	}
	var buf [1 + MaxStatsFrame]byte
	buf[0] = FlowStats
	frame, err := AppendStatsReport(buf[:1], r)
	if err != nil {
		return err
	}
	if c.tunnelSend != nil {
		if !c.tunnelSend(frame) {
			return c.enqueueError()
		}
		return nil
	}
	if c.qc == nil {
		return context.Canceled
	}
	if !r.Final {
		if !c.enqueue(FlowStats, frame[1:]) {
			return c.enqueueError()
		}
		return nil
	}
	// Preserve ordering: flush any queued periodic FlowStats frames before Final.
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	var pending [][]byte
	c.outMu.Lock()
	if c.outCount > 0 {
		writeIdx := 0
		for off := 0; off < c.outCount; off++ {
			pos := (c.outHead + off) % outQueueCap
			if c.flows[pos] == FlowStats {
				cp := make([]byte, c.lens[pos])
				copy(cp, c.slots[pos][:c.lens[pos]])
				pending = append(pending, cp)
				continue
			}
			dst := (c.outHead + writeIdx) % outQueueCap
			if dst != pos {
				c.lens[dst] = c.lens[pos]
				c.flows[dst] = c.flows[pos]
				c.enqueuedAt[dst] = c.enqueuedAt[pos]
				copy(c.slots[dst][:c.lens[pos]], c.slots[pos][:c.lens[pos]])
			}
			writeIdx++
		}
		c.outCount = writeIdx
	}
	c.outMu.Unlock()
	for _, pf := range pending {
		c.recordDatagramErr(c.qc.SendDatagram(pf))
	}
	err = c.qc.SendDatagram(frame)
	c.recordDatagramErr(err)
	return err
}

func (c *Conn) enqueue(flow uint64, pkt []byte) bool {
	if flow > maxFlowID {
		return false
	}
	select {
	case <-c.doneCh:
		return false
	case <-c.ctx.Done():
		return false
	default:
	}
	if c.tunnelSend != nil {
		bp := dgramPool.Get().(*[]byte)
		d := AppendFlowDatagram((*bp)[:0], flow, pkt)
		ok := c.tunnelSend(d)
		*bp = d[:0]
		dgramPool.Put(bp)
		return ok
	}
	if c.qc == nil {
		return false
	}
	c.outMu.Lock()
	var idx int
	if c.outCount < outQueueCap {
		idx = (c.outHead + c.outCount) % outQueueCap
		c.outCount++
	} else {
		// When full, evict the oldest queued RTP packet so fresh audio and control
		// frames (RTCP, stats, ephemeral) survive congestion.
		victim := -1
		for off := 0; off < c.outCount; off++ {
			pos := (c.outHead + off) % outQueueCap
			if c.flows[pos] == FlowRTP {
				victim = pos
				break
			}
		}
		if victim < 0 {
			c.outMu.Unlock()
			return false
		}
		// Compact slots after victim to preserve FIFO order.
		tail := (c.outHead + c.outCount - 1) % outQueueCap
		for pos := victim; pos != tail; {
			next := (pos + 1) % outQueueCap
			c.lens[pos] = c.lens[next]
			c.flows[pos] = c.flows[next]
			c.enqueuedAt[pos] = c.enqueuedAt[next]
			copy(c.slots[pos][:c.lens[next]], c.slots[next][:c.lens[next]])
			pos = next
		}
		idx = tail
	}
	d := AppendFlowDatagram(c.slots[idx][:0], flow, pkt)
	c.lens[idx] = len(d)
	c.flows[idx] = flow
	c.enqueuedAt[idx] = time.Now()
	c.outMu.Unlock()
	select {
	case c.outNotify <- struct{}{}:
	default:
	}
	return true
}

// Stop detaches the sink and cancels inbound/outbound/ephemeral loops without
// waiting for them to exit. Call Wait outside callback-reachable paths after
// closing the underlying *quic.Conn so blocked datagram operations unblock.
func (c *Conn) Stop() {
	c.once.Do(func() {
		c.mu.Lock()
		c.sink = nil
		c.ephemQueue.reset()
		c.mu.Unlock()
		close(c.doneCh)
		c.cancel()
	})
}

// Wait blocks until inbound and outbound loops have exited.
func (c *Conn) Wait() {
	c.wg.Wait()
}

func currentGID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		return 0
	}
	for i := range len(prefix) {
		if buf[i] != prefix[i] {
			return 0
		}
	}
	var id uint64
	parsed := false
	for i := len(prefix); i < n; i++ {
		b := buf[i]
		if b == ' ' {
			if parsed {
				return id
			}
			return 0
		}
		if b < '0' || b > '9' {
			return 0
		}
		id = id*10 + uint64(b-'0')
		parsed = true
	}
	return 0
}

// Close stops inbound and outbound loops and waits for them to exit.
// It does not close the underlying *quic.Conn. When invoked synchronously from
// a sink callback on readLoop or ephemLoop, Close skips Wait to avoid deadlock.
func (c *Conn) Close() {
	c.Stop()
	gid := currentGID()
	if gid != 0 && (gid == c.readGID.Load() || gid == c.ephemGID.Load()) {
		return
	}
	c.Wait()
}

func (c *Conn) writeLoop() {
	defer c.wg.Done()
	var frame [1 + MaxRTPDatagram]byte
	for {
		select {
		case <-c.doneCh:
			return
		case <-c.ctx.Done():
			return
		case <-c.outNotify:
		}
		for {
			select {
			case <-c.doneCh:
				return
			case <-c.ctx.Done():
				return
			default:
			}
			// Check the head before acquiring statsMu so unrelated RTP, RTCP,
			// and Ephemeral sends never wait on or hold statsMu.
			c.outMu.Lock()
			if c.outCount == 0 {
				c.outMu.Unlock()
				break
			}
			headFlow := c.flows[c.outHead]
			if headFlow != FlowStats {
				idx := c.outHead
				c.outHead = (c.outHead + 1) % outQueueCap
				c.outCount--
				flow := headFlow
				enq := c.enqueuedAt[idx]
				n := copy(frame[:], c.slots[idx][:c.lens[idx]])
				c.outMu.Unlock()
				if flow != FlowRTP || time.Since(enq) <= maxQueuedRTPAge {
					c.recordDatagramErr(c.qc.SendDatagram(frame[:n]))
				}
				continue
			}
			c.outMu.Unlock()
			// Serialize FlowStats dequeue/send with SendStats(Final) so a
			// periodic report cannot land after its final report.
			c.statsMu.Lock()
			c.outMu.Lock()
			if c.outCount == 0 {
				c.outMu.Unlock()
				c.statsMu.Unlock()
				break
			}
			idx := c.outHead
			c.outHead = (c.outHead + 1) % outQueueCap
			c.outCount--
			flow := c.flows[idx]
			enq := c.enqueuedAt[idx]
			n := copy(frame[:], c.slots[idx][:c.lens[idx]])
			c.outMu.Unlock()
			if flow == FlowStats {
				c.recordDatagramErr(c.qc.SendDatagram(frame[:n]))
				c.statsMu.Unlock()
				continue
			}
			c.statsMu.Unlock()
			if flow != FlowRTP || time.Since(enq) <= maxQueuedRTPAge {
				c.recordDatagramErr(c.qc.SendDatagram(frame[:n]))
			}
		}
	}
}

// HandleDatagram parses one flow-prefixed media/stats/ephemeral frame and
// dispatches it through the same validation, generation fencing, and stats gate
// as the QUIC datagram reader loop. Safe to call from a tunnel ReadFrame loop.
func (c *Conn) HandleDatagram(frame []byte) {
	var statsScratch [MaxStatsTracks]TrackRxStats
	c.handleDatagram(frame, statsScratch[:0])
}

func (c *Conn) handleDatagram(d []byte, statsScratch []TrackRxStats) {
	select {
	case <-c.doneCh:
		return
	case <-c.ctx.Done():
		return
	default:
	}
	flow, pkt, err := ParseFlowDatagram(d)
	if err != nil {
		return
	}
	switch flow {
	case FlowRTP:
		c.handleRTP(pkt)
	case FlowRTCP:
		c.handleRTCP(pkt)
	case FlowStats:
		c.handleStats(pkt, statsScratch[:0])
	case FlowEphemeral:
		c.handleEphemeral(pkt)
	}
}

// preSinkHold caps how long readLoop leaves inbound QUIC datagrams queued in
// quic-go before the first non-nil SetSink. Once elapsed, readLoop drains and
// discards stale pre-attach datagrams rather than delivering a multi-second
// burst after a stalled attach.
var preSinkHold = 800 * time.Millisecond

func (c *Conn) readLoop() {
	c.readGID.Store(currentGID())
	defer c.wg.Done()
	// A client sends audio right behind Attach, before the server has accepted it and bound a
	// sink. Until then datagrams stay in quic-go's receive queue (at most 128), bounded by
	// preSinkHold so a stalled attach never replays seconds of stale audio.
	hold := preSinkHold
	if hold > 0 {
		timer := time.NewTimer(hold)
		select {
		case <-c.sinkBound:
			timer.Stop()
		case <-timer.C:
		case <-c.ctx.Done():
			timer.Stop()
			return
		}
	}
	var statsScratch [MaxStatsTracks]TrackRxStats
	for {
		d, err := c.qc.ReceiveDatagram(c.ctx)
		if err != nil {
			return
		}
		c.handleDatagram(d, statsScratch[:0])
	}
}

func (c *Conn) handleRTP(pkt []byte) {
	// FlowRTP (flow 0) is already demultiplexed from FlowRTCP (flow 1) by flow ID,
	// so do not apply RFC 5761 IsRTCP checks (which drop marker-set PT 64..95).
	if len(pkt) <= MinRTP || len(pkt) > MaxRTPDatagram {
		return
	}
	if _, ok := RTPPayload(pkt); !ok {
		return
	}
	c.mu.Lock()
	sink := c.sink
	c.mu.Unlock()
	if sink != nil {
		sink.OnRTP(pkt)
	}
}

func (c *Conn) handleRTCP(pkt []byte) {
	if len(pkt) > MaxRTPDatagram {
		return
	}
	now := time.Now()
	c.mu.Lock()
	sink := c.sink
	if sink == nil || !c.rtcp.allow(now) {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	pkts, err := ParseCompound(pkt)
	if err != nil {
		return
	}
	sink.OnRTCP(pkts)
}

func (c *Conn) handleEphemeral(pkt []byte) {
	if len(pkt) == 0 || len(pkt) > MaxRTPDatagram {
		return
	}
	c.mu.Lock()
	es, ok := c.sink.(EphemeralSink)
	if !ok {
		c.mu.Unlock()
		return
	}
	select {
	case <-c.doneCh:
		c.mu.Unlock()
		return
	default:
	}
	if c.ephemNotify == nil {
		c.mu.Unlock()
		es.OnEphemeral(pkt)
		return
	}
	c.ephemQueue.push(pkt)
	c.mu.Unlock()
	select {
	case c.ephemNotify <- struct{}{}:
	default:
	}
}

func (c *Conn) ephemLoop() {
	c.ephemGID.Store(currentGID())
	defer c.wg.Done()
	for {
		select {
		case <-c.doneCh:
			return
		case <-c.ctx.Done():
			return
		case <-c.ephemNotify:
		}
		for {
			select {
			case <-c.doneCh:
				return
			case <-c.ctx.Done():
				return
			default:
			}
			c.mu.Lock()
			es, ok := c.sink.(EphemeralSink)
			if !ok {
				c.ephemQueue.reset()
				c.mu.Unlock()
				break
			}
			msg, has := c.ephemQueue.pop(nil)
			c.mu.Unlock()
			if !has {
				break
			}
			es.OnEphemeral(msg)
		}
	}
}

func (c *Conn) handleStats(pkt []byte, scratch []TrackRxStats) {
	if !IsStatsFrame(pkt) {
		return
	}
	report, err := ParseStatsReportInto(pkt, scratch)
	if err != nil {
		return
	}
	now := time.Now()
	c.mu.Lock()
	sink := c.sink
	gen := c.gen
	if sink == nil || !c.stats.allow(report.Seq, report.Final, now) {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()

	var rtt time.Duration
	if c.qc != nil {
		rtt = c.Stats().SmoothedRTT
	}
	if len(report.Tracks) > 0 {
		tracks := make([]TrackRxStats, len(report.Tracks))
		copy(tracks, report.Tracks)
		report.Tracks = tracks
	} else {
		report.Tracks = nil
	}
	sink.OnStats(StatsSnapshot{Report: report, RTT: rtt, AttachmentGen: gen})
}
