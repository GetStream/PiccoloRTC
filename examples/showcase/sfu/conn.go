package main

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"
)

type activeConn struct {
	id          uint64
	node        *SFUNode
	transport   string
	fc          piccolo.ReliableConn
	mc          *quicmedia.Conn
	qc          *quic.Conn
	batchMu     sync.Mutex
	closed      bool
	writeCh     chan []byte
	uniTxSem    chan struct{}
	customMsgID atomic.Uint32
	doneCh      chan struct{}
	readDone    chan struct{}
	lastRead    *atomic.Int64
	closeOnce   sync.Once
}

func newActiveConn(id uint64, node *SFUNode, transport string, fc piccolo.ReliableConn, mc *quicmedia.Conn, qc *quic.Conn) *activeConn {
	c := &activeConn{
		id: id, node: node, transport: transport, fc: fc, mc: mc, qc: qc,
		writeCh: make(chan []byte, writeQueueCap), uniTxSem: make(chan struct{}, piccolo.MaxIncomingUniStreams),
		doneCh: make(chan struct{}), readDone: make(chan struct{}),
	}
	go func() {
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
	}()
	return c
}

func (c *activeConn) enqueue(frames ...[]byte) bool {
	if len(frames) == 0 || len(frames) > cap(c.writeCh) {
		return false
	}
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	if c.closed || isClosed(c.doneCh) {
		return false
	}
	if cap(c.writeCh)-len(c.writeCh) < len(frames) {
		go c.sendCloseAndShutdown(piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED)
		return false
	}
	for _, f := range frames {
		if len(f) == 0 {
			continue
		}
		c.writeCh <- slices.Clone(f)
	}
	return true
}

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

func (c *activeConn) sendEvent(frameType byte, msg vtFrame) bool {
	raw, err := piccolo.MarshalTypedFrame(frameType, msg)
	return err == nil && c.enqueue(raw)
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
		if isClosed(c.doneCh) {
			return false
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
	return err == nil && c.enqueue(frags...)
}

func (c *activeConn) sendCloseAndShutdown(code piccolopb.CloseCode) {
	c.closeInternal(code, true)
}

func (c *activeConn) sendCloseFromReader(code piccolopb.CloseCode) {
	c.closeInternal(code, false)
}

func (c *activeConn) closeInternal(code piccolopb.CloseCode, waitRead bool) {
	c.closeOnce.Do(func() {
		if c.mc != nil {
			c.mc.SetSink(nil, 0)
			c.mc.Stop()
		}
		var final []byte
		if code != piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED {
			final, _ = piccolo.MarshalTypedFrame(piccolo.FrameServerClose, &piccolopb.Close{Code: code})
		}
		sent := c.closeWriteQueue(final)
		waitCh(c.doneCh, 250*time.Millisecond)
		if sent && waitRead {
			waitCh(c.readDone, 250*time.Millisecond)
		}
		_ = c.fc.Close()
	})
}

func (c *activeConn) closeNow() { c.closeInternal(piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED, false) }

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func waitCh(ch <-chan struct{}, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ch:
	case <-t.C:
	}
}

func (n *SFUNode) serveConn(ctx context.Context, fc piccolo.ReliableConn, mc *quicmedia.Conn, qc *quic.Conn, transport string, lastRead *atomic.Int64) {
	h := n.hub
	h.mu.Lock()
	h.nextConnID++
	connID := h.nextConnID
	h.mu.Unlock()

	ac := newActiveConn(connID, n, transport, fc, mc, qc)
	ac.lastRead = lastRead
	defer ac.closeNow()
	defer close(ac.readDone)

	attCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	rxBuf := make([]byte, 0, 4096)
	raw, err := fc.ReadFrame(attCtx, rxBuf)
	cancel()
	if err != nil {
		return
	}
	att := &piccolopb.Attach{}
	if len(raw) == 0 || raw[0] != piccolo.FrameAttach || proto.Unmarshal(raw[1:], att) != nil {
		ac.sendCloseFromReader(piccolopb.CloseCode_CLOSE_CODE_INVALID)
		return
	}
	sess, closeCode := h.handleAttach(n, ac, att)
	if closeCode != piccolopb.CloseCode_CLOSE_CODE_UNSPECIFIED {
		ac.sendCloseFromReader(closeCode)
		return
	}
	defer h.detachConn(sess, ac)

	uniCtx, uniCancel := context.WithCancel(ctx)
	var uniWG sync.WaitGroup
	defer func() { uniCancel(); uniWG.Wait() }()
	if qc != nil {
		uniWG.Add(1)
		go func() { defer uniWG.Done(); h.acceptUniStreams(uniCtx, sess, ac, qc) }()
	}

	asm := piccolo.NewWireFragmentAssembler(piccolo.MaxUniStreamMessageBytes, piccolo.FrameClientEvent)
	defer asm.Reset()
	invalid := func() { ac.sendCloseFromReader(piccolopb.CloseCode_CLOSE_CODE_INVALID) }

	for {
		b, err := fc.ReadFrame(ctx, rxBuf[:0])
		if err != nil {
			return
		}
		rxBuf = b
		if len(b) == 0 {
			invalid()
			return
		}
		switch b[0] {
		case piccolo.FramePublish:
			pub := &piccolopb.Publish{}
			if proto.Unmarshal(b[1:], pub) != nil || len(pub.Tracks) > maxTracks || !validTrackLimits(pub.Tracks) {
				invalid()
				return
			}
			h.handlePublish(sess, ac, pub)
		case piccolo.FrameSubscribe:
			sub := &piccolopb.Subscribe{}
			if proto.Unmarshal(b[1:], sub) != nil || len(sub.Subscriptions) > maxSubscriptions {
				invalid()
				return
			}
			h.handleSubscribe(sess, ac, sub)
		case piccolo.FrameClientEvent:
			if len(b[1:]) > 1+piccolo.MaxCustomEventName+piccolo.MaxCustomEventSingleData {
				invalid()
				return
			}
			ce, cErr := piccolo.DecodeCustomEvent(b[1:], true)
			if cErr != nil || len(ce.Data) > piccolo.MaxCustomEventSingleData {
				invalid()
				return
			}
			if h.isCurrentConn(sess, ac) {
				h.handleCustomEvent(sess, ce, true)
			}
		case piccolo.FrameFragment:
			if qc != nil {
				invalid()
				return
			}
			full, fErr := asm.Push(b[1:])
			if fErr != nil {
				invalid()
				return
			}
			if len(full) == 0 {
				continue
			}
			if full[0] != piccolo.FrameClientEvent {
				invalid()
				return
			}
			ce, cErr := piccolo.DecodeCustomEvent(full[1:], true)
			if cErr != nil {
				invalid()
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
			invalid()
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
			if rErr == nil && len(raw) > 0 && raw[0] == piccolo.FrameClientEvent {
				if ce, cErr := piccolo.DecodeCustomEvent(raw[1:], true); cErr == nil && h.isCurrentConn(sess, ac) {
					h.handleCustomEvent(sess, ce, true)
				}
			}
		}(st)
	}
}
