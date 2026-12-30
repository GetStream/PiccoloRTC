package piccolo

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

const (
	// mediaTunnelPrefixMax marks frames with frame[0] < 0x08 as tunneled quicmedia
	// flow datagrams: 0x00..0x03 are FrameRTP..FrameEphemeral and 0x04..0x07 are
	// reserved flow IDs that quicmedia drops. Signaling frame types start at 0x10.
	mediaTunnelPrefixMax = 0x08
	tunnelMediaQueueCap  = 64
	tunnelMaxPooledBytes = 1 + quicmedia.MaxRTPDatagram
	tunnelMaxRTPAge      = 800 * time.Millisecond
)

type tunnelMediaItem struct {
	bp         *[]byte
	enqueuedAt time.Time
}

var tunnelBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, tunnelMaxPooledBytes)
		return &b
	},
}

type tunnelWriteReq struct {
	ctx        context.Context
	frame      []byte
	flushStats bool
	done       chan error
}

type tunnelConn struct {
	inner        ReliableConn
	mc           *quicmedia.Conn
	ctx          context.Context
	cancel       context.CancelFunc
	sigCh        chan tunnelWriteReq
	mediaMu      sync.Mutex
	mediaBuf     [tunnelMediaQueueCap]tunnelMediaItem
	mediaHead    int
	mediaCount   int
	pendingFinal *[]byte
	mediaNotify  chan struct{}
	stopCh       chan struct{}
	doneCh       chan struct{}

	closeOnce      sync.Once
	innerCloseOnce sync.Once
	closeErr       error
}

// WrapMediaTunnel multiplexes signaling frames (frame[0] >= 0x08) and
// quicmedia flow datagrams (frame[0] < 0x08) over one ReliableConn (TLS/TCP or
// WSS) with strict signaling write priority and a bounded, non-blocking media
// queue (cap 64, drop on full).
func WrapMediaTunnel(ctx context.Context, inner ReliableConn) (ReliableConn, *quicmedia.Conn) {
	if ctx == nil {
		ctx = context.Background()
	}
	tCtx, cancel := context.WithCancel(ctx)
	t := &tunnelConn{
		inner:       inner,
		ctx:         tCtx,
		cancel:      cancel,
		sigCh:       make(chan tunnelWriteReq),
		mediaNotify: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		doneCh:      make(chan struct{}),
	}
	t.mc = quicmedia.NewTunnelConn(tCtx, t.enqueueMedia)
	go t.writerLoop()
	return t, t.mc
}

func (t *tunnelConn) Transport() string {
	if tr, ok := t.inner.(interface{ Transport() string }); ok {
		return tr.Transport()
	}
	return ""
}

func (t *tunnelConn) RemoteAddr() net.Addr {
	if ra, ok := t.inner.(interface{ RemoteAddr() net.Addr }); ok {
		return ra.RemoteAddr()
	}
	return nil
}

// Unwrap exposes the underlying ReliableConn for transport-specific helpers
// such as server-side WebSocket keepalive pings.
func (t *tunnelConn) Unwrap() ReliableConn {
	return t.inner
}

// SendDatagram sends one unreliable FlowEphemeral (flow 3) frame over the
// bounded lower-priority media tunnel queue, returning quicmedia.ErrQueueFull
// when full.
func (t *tunnelConn) SendDatagram(frame []byte) error {
	return t.mc.SendDatagram(frame)
}

func (t *tunnelConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	buf := dst[:0]
	for {
		frame, err := t.inner.ReadFrame(ctx, buf)
		if err != nil {
			return nil, err
		}
		if len(frame) > 0 && frame[0] < mediaTunnelPrefixMax {
			t.mc.HandleDatagram(frame)
			buf = frame[:0]
			continue
		}
		return frame, nil
	}
}

func (t *tunnelConn) WriteFrame(ctx context.Context, frame []byte) error {
	if len(frame) == 0 {
		return errors.New("piccolo: empty frame")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-t.stopCh:
		return ErrClosed
	case <-t.doneCh:
		return ErrClosed
	default:
	}
	req := tunnelWriteReq{
		ctx:   ctx,
		frame: frame,
		done:  make(chan error, 1),
	}
	select {
	case t.sigCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-t.stopCh:
		return ErrClosed
	case <-t.doneCh:
		return ErrClosed
	}
	// The unbuffered handoff guarantees writeSig will reply before the writer exits.
	// Keep the caller's frame alive until the write completes.
	return <-req.done
}

func isFinalStatsFrame(frame []byte) bool {
	return len(frame) >= 2 &&
		frame[0] == quicmedia.FlowStats &&
		frame[1]>>4 == quicmedia.StatsVersion &&
		frame[1]&quicmedia.StatsFlagFinal != 0
}

func (t *tunnelConn) flushFinalStats(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-t.stopCh:
		return ErrClosed
	case <-t.doneCh:
		return ErrClosed
	default:
	}
	req := tunnelWriteReq{
		ctx:        ctx,
		flushStats: true,
		done:       make(chan error, 1),
	}
	select {
	case t.sigCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-t.stopCh:
		return ErrClosed
	case <-t.doneCh:
		return ErrClosed
	}
	return <-req.done
}

func (t *tunnelConn) enqueueMedia(frame []byte) bool {
	if len(frame) == 0 {
		return false
	}
	select {
	case <-t.stopCh:
		return false
	case <-t.doneCh:
		return false
	case <-t.ctx.Done():
		return false
	default:
	}
	t.mediaMu.Lock()
	if t.ctx.Err() != nil {
		t.mediaMu.Unlock()
		return false
	}
	final := isFinalStatsFrame(frame)
	if frame[0] == quicmedia.FlowStats && t.pendingFinal != nil {
		if !final {
			t.mediaMu.Unlock()
			return false
		}
		bp := tunnelBufPool.Get().(*[]byte)
		*bp = append((*bp)[:0], frame...)
		t.putBuf(t.pendingFinal)
		t.pendingFinal = bp
		t.mediaMu.Unlock()
		select {
		case t.mediaNotify <- struct{}{}:
		default:
		}
		return true
	}
	var idx int
	if t.mediaCount < tunnelMediaQueueCap {
		idx = (t.mediaHead + t.mediaCount) % tunnelMediaQueueCap
		t.mediaCount++
	} else {
		// Evict oldest FlowEphemeral first; non-ephemeral frames may also evict
		// oldest FlowRTP, preserving FlowRTCP and FlowStats under congestion.
		victim := -1
		targets := [2]byte{quicmedia.FlowEphemeral, quicmedia.FlowRTP}
		search := targets[:]
		if frame[0] == quicmedia.FlowEphemeral {
			search = targets[:1]
		}
		for _, targetFlow := range search {
			for off := 0; off < t.mediaCount; off++ {
				pos := (t.mediaHead + off) % tunnelMediaQueueCap
				if (*t.mediaBuf[pos].bp)[0] == targetFlow {
					victim = pos
					break
				}
			}
			if victim >= 0 {
				break
			}
		}
		if victim < 0 {
			if !final {
				t.mediaMu.Unlock()
				return false
			}
			// Keep a single reserved slot for FINAL even when mediaBuf is full of control frames.
			bp := tunnelBufPool.Get().(*[]byte)
			*bp = append((*bp)[:0], frame...)
			if t.pendingFinal != nil {
				t.putBuf(t.pendingFinal)
			}
			t.pendingFinal = bp
			t.mediaMu.Unlock()
			select {
			case t.mediaNotify <- struct{}{}:
			default:
			}
			return true
		}
		t.putBuf(t.mediaBuf[victim].bp)
		tail := (t.mediaHead + t.mediaCount - 1) % tunnelMediaQueueCap
		for pos := victim; pos != tail; {
			next := (pos + 1) % tunnelMediaQueueCap
			t.mediaBuf[pos] = t.mediaBuf[next]
			pos = next
		}
		idx = tail
	}
	bp := tunnelBufPool.Get().(*[]byte)
	*bp = append((*bp)[:0], frame...)
	t.mediaBuf[idx] = tunnelMediaItem{bp: bp, enqueuedAt: time.Now()}
	t.mediaMu.Unlock()
	select {
	case t.mediaNotify <- struct{}{}:
	default:
	}
	return true
}

func mediaFlowRank(flow byte) int {
	switch flow {
	case quicmedia.FlowRTCP, quicmedia.FlowStats:
		return 0
	case quicmedia.FlowRTP:
		return 1
	default:
		return 2
	}
}

func (t *tunnelConn) popMedia() (tunnelMediaItem, bool) {
	t.mediaMu.Lock()
	defer t.mediaMu.Unlock()
	if t.mediaCount == 0 {
		if t.pendingFinal == nil {
			return tunnelMediaItem{}, false
		}
		bp := t.pendingFinal
		t.pendingFinal = nil
		return tunnelMediaItem{bp: bp}, true
	}
	pick := t.mediaHead
	bestRank := mediaFlowRank((*t.mediaBuf[pick].bp)[0])
	if bestRank > 0 {
		for off := 1; off < t.mediaCount; off++ {
			pos := (t.mediaHead + off) % tunnelMediaQueueCap
			if r := mediaFlowRank((*t.mediaBuf[pos].bp)[0]); r < bestRank {
				pick = pos
				bestRank = r
				if bestRank == 0 {
					break
				}
			}
		}
	}
	item := t.mediaBuf[pick]
	if pick == t.mediaHead {
		t.mediaBuf[pick] = tunnelMediaItem{}
		t.mediaHead = (t.mediaHead + 1) % tunnelMediaQueueCap
	} else {
		tail := (t.mediaHead + t.mediaCount - 1) % tunnelMediaQueueCap
		for pos := pick; pos != tail; {
			next := (pos + 1) % tunnelMediaQueueCap
			t.mediaBuf[pos] = t.mediaBuf[next]
			pos = next
		}
		t.mediaBuf[tail] = tunnelMediaItem{}
	}
	t.mediaCount--
	if t.mediaCount > 0 || t.pendingFinal != nil {
		select {
		case t.mediaNotify <- struct{}{}:
		default:
		}
	}
	return item, true
}

func (t *tunnelConn) popPendingFlowStats() []*[]byte {
	t.mediaMu.Lock()
	defer t.mediaMu.Unlock()
	var out []*[]byte
	if t.mediaCount > 0 {
		writeOff := 0
		for off := 0; off < t.mediaCount; off++ {
			pos := (t.mediaHead + off) % tunnelMediaQueueCap
			item := t.mediaBuf[pos]
			if len(*item.bp) > 0 && (*item.bp)[0] == quicmedia.FlowStats {
				out = append(out, item.bp)
				t.mediaBuf[pos] = tunnelMediaItem{}
				continue
			}
			dst := (t.mediaHead + writeOff) % tunnelMediaQueueCap
			if dst != pos {
				t.mediaBuf[dst] = item
				t.mediaBuf[pos] = tunnelMediaItem{}
			}
			writeOff++
		}
		t.mediaCount = writeOff
	}
	if t.pendingFinal != nil {
		out = append(out, t.pendingFinal)
		t.pendingFinal = nil
	}
	return out
}

func (t *tunnelConn) flushFlowStats(ctx context.Context) error {
	pending := t.popPendingFlowStats()
	for i, bp := range pending {
		if err := ctx.Err(); err != nil {
			for _, rem := range pending[i:] {
				t.putBuf(rem)
			}
			return err
		}
		err := t.inner.WriteFrame(ctx, *bp)
		t.putBuf(bp)
		if err != nil {
			for _, rem := range pending[i+1:] {
				t.putBuf(rem)
			}
			return err
		}
	}
	return nil
}

func (t *tunnelConn) putBuf(bp *[]byte) {
	if cap(*bp) <= tunnelMaxPooledBytes {
		*bp = (*bp)[:0]
		tunnelBufPool.Put(bp)
	}
}

func (t *tunnelConn) drainMedia() {
	t.mediaMu.Lock()
	for t.mediaCount > 0 {
		item := t.mediaBuf[t.mediaHead]
		t.mediaBuf[t.mediaHead] = tunnelMediaItem{}
		t.mediaHead = (t.mediaHead + 1) % tunnelMediaQueueCap
		t.mediaCount--
		t.putBuf(item.bp)
	}
	if t.pendingFinal != nil {
		t.putBuf(t.pendingFinal)
		t.pendingFinal = nil
	}
	t.mediaMu.Unlock()
}

func (t *tunnelConn) writeSig(req tunnelWriteReq) error {
	if err := req.ctx.Err(); err != nil {
		req.done <- err
		return nil
	}
	if req.flushStats {
		err := t.flushFlowStats(req.ctx)
		req.done <- err
		return err
	}
	if len(req.frame) > 0 && req.frame[0] == FrameClientClose {
		if err := t.flushFlowStats(req.ctx); err != nil {
			req.done <- err
			return err
		}
	}
	err := t.inner.WriteFrame(req.ctx, req.frame)
	req.done <- err
	return err
}

func (t *tunnelConn) writeMedia(item tunnelMediaItem) error {
	frame := *item.bp
	defer t.putBuf(item.bp)
	if len(frame) > 0 && frame[0] == quicmedia.FlowRTP && time.Since(item.enqueuedAt) > tunnelMaxRTPAge {
		return nil
	}
	return t.inner.WriteFrame(t.ctx, frame)
}

func (t *tunnelConn) closeInner() error {
	t.innerCloseOnce.Do(func() {
		t.closeErr = t.inner.Close()
	})
	return t.closeErr
}

func (t *tunnelConn) writerLoop() {
	defer func() {
		t.mc.Stop()
		t.cancel()
		t.drainMedia()
		_ = t.closeInner()
		close(t.doneCh)
	}()
	for {
		select {
		case <-t.stopCh:
			return
		case <-t.ctx.Done():
			return
		default:
		}
		// Strict signaling priority: always drain sigCh before considering mediaNotify.
		select {
		case req := <-t.sigCh:
			if err := t.writeSig(req); err != nil {
				return
			}
			continue
		default:
		}
		select {
		case <-t.stopCh:
			return
		case <-t.ctx.Done():
			return
		case req := <-t.sigCh:
			if err := t.writeSig(req); err != nil {
				return
			}
		case <-t.mediaNotify:
			// Drain any signaling frames that arrived concurrently before writing media.
			for {
				select {
				case <-t.stopCh:
					return
				case <-t.ctx.Done():
					return
				case req := <-t.sigCh:
					if err := t.writeSig(req); err != nil {
						return
					}
					continue
				default:
				}
				break
			}
			item, ok := t.popMedia()
			if !ok {
				continue
			}
			if err := t.writeMedia(item); err != nil {
				return
			}
		}
	}
}

func (t *tunnelConn) Close() error {
	t.closeOnce.Do(func() {
		t.mc.Stop()
		close(t.stopCh)
		t.cancel()
		_ = t.closeInner()
		<-t.doneCh
	})
	return t.closeErr
}
