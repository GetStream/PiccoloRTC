package piccolo

import (
	"context"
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
	tunnelMaxRTPAge      = 250 * time.Millisecond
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
	ctx   context.Context
	frame []byte
	done  chan error
}

type tunnelConn struct {
	inner       ReliableConn
	mc          *quicmedia.Conn
	ctx         context.Context
	cancel      context.CancelFunc
	sigCh       chan tunnelWriteReq
	mediaMu     sync.Mutex
	mediaBuf    [tunnelMediaQueueCap]tunnelMediaItem
	mediaHead   int
	mediaCount  int
	mediaNotify chan struct{}
	stopCh      chan struct{}
	doneCh      chan struct{}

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
	// Once handed off over the unbuffered sigCh, wait for writer completion or
	// tunnel close so caller-owned frame buffers are never reused mid-write.
	select {
	case err := <-req.done:
		return err
	case <-t.doneCh:
		select {
		case err := <-req.done:
			return err
		default:
			return ErrClosed
		}
	}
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
	flow := frame[0]
	t.mediaMu.Lock()
	if t.ctx.Err() != nil {
		t.mediaMu.Unlock()
		return false
	}
	var idx int
	if t.mediaCount < tunnelMediaQueueCap {
		idx = (t.mediaHead + t.mediaCount) % tunnelMediaQueueCap
		t.mediaCount++
	} else if flow == quicmedia.FlowRTP {
		// Evict only the oldest queued RTP frame so RTCP, stats, and ephemeral
		// control frames survive congestion.
		victim := -1
		for off := 0; off < t.mediaCount; off++ {
			pos := (t.mediaHead + off) % tunnelMediaQueueCap
			if (*t.mediaBuf[pos].bp)[0] == quicmedia.FlowRTP {
				victim = pos
				break
			}
		}
		if victim < 0 {
			t.mediaMu.Unlock()
			return false
		}
		t.putBuf(t.mediaBuf[victim].bp)
		tail := (t.mediaHead + t.mediaCount - 1) % tunnelMediaQueueCap
		for pos := victim; pos != tail; {
			next := (pos + 1) % tunnelMediaQueueCap
			t.mediaBuf[pos] = t.mediaBuf[next]
			pos = next
		}
		idx = tail
	} else {
		t.mediaMu.Unlock()
		return false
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

func (t *tunnelConn) popMedia() (tunnelMediaItem, bool) {
	t.mediaMu.Lock()
	defer t.mediaMu.Unlock()
	if t.mediaCount == 0 {
		return tunnelMediaItem{}, false
	}
	item := t.mediaBuf[t.mediaHead]
	t.mediaBuf[t.mediaHead] = tunnelMediaItem{}
	t.mediaHead = (t.mediaHead + 1) % tunnelMediaQueueCap
	t.mediaCount--
	if t.mediaCount > 0 {
		select {
		case t.mediaNotify <- struct{}{}:
		default:
		}
	}
	return item, true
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
	t.mediaMu.Unlock()
}

func (t *tunnelConn) writeSig(req tunnelWriteReq) error {
	if err := req.ctx.Err(); err != nil {
		req.done <- err
		return nil
	}
	err := t.inner.WriteFrame(req.ctx, req.frame)
	req.done <- err
	return err
}

func (t *tunnelConn) writeMedia(item tunnelMediaItem) error {
	frame := *item.bp
	if len(frame) > 0 && frame[0] == quicmedia.FlowRTP && time.Since(item.enqueuedAt) > tunnelMaxRTPAge {
		t.putBuf(item.bp)
		return nil
	}
	err := t.inner.WriteFrame(t.ctx, frame)
	t.putBuf(item.bp)
	return err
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
