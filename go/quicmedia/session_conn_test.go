package quicmedia

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

type fakeDatagramConn struct {
	ctx    context.Context
	cancel context.CancelFunc
	inCh   chan []byte
	mu     sync.Mutex
	sent   [][]byte
}

func newFakeDatagramConn() *fakeDatagramConn {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeDatagramConn{
		ctx:    ctx,
		cancel: cancel,
		inCh:   make(chan []byte, 8),
	}
}

func (f *fakeDatagramConn) Context() context.Context { return f.ctx }
func (f *fakeDatagramConn) RemoteAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443}
}
func (f *fakeDatagramConn) SupportsDatagrams() bool { return true }
func (f *fakeDatagramConn) ConnectionStats() quic.ConnectionStats {
	return quic.ConnectionStats{}
}

func (f *fakeDatagramConn) SendDatagram(b []byte) error {
	cp := append([]byte(nil), b...)
	f.mu.Lock()
	f.sent = append(f.sent, cp)
	f.mu.Unlock()
	return nil
}

func (f *fakeDatagramConn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	select {
	case d := <-f.inCh:
		return d, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSessionConn_DatagramInterface(t *testing.T) {
	nilCtx := newFakeDatagramConn()
	nilCtx.cancel()
	nilCtx.ctx = nil
	require.Nil(t, NewFlowSessionDatagramSender(nilCtx, FlowEphemeral))
	require.Nil(t, NewSessionConn(nilCtx))

	dc := newFakeDatagramConn()
	t.Cleanup(dc.cancel)

	c := NewSessionConn(dc)
	t.Cleanup(func() {
		c.Close()
		c.Wait()
	})
	sink := &recordingSink{}
	c.SetSink(sink, 1)

	pkt := []byte{0x80, DefaultPayloadType, 0, 7, 0, 0, 0, 0x20, 0, 0, 0, 0x42, 0xab}
	dc.inCh <- AppendFlowDatagram(nil, FlowRTP, pkt)
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 1
	}, 2*time.Second, 5*time.Millisecond)

	require.True(t, c.SendRTP(pkt))
	require.Eventually(t, func() bool {
		dc.mu.Lock()
		defer dc.mu.Unlock()
		return len(dc.sent) == 1
	}, 2*time.Second, 5*time.Millisecond)
	dc.mu.Lock()
	flow, got, err := ParseFlowDatagram(dc.sent[0])
	dc.mu.Unlock()
	require.NoError(t, err)
	require.Equal(t, uint64(FlowRTP), flow)
	require.Equal(t, pkt, got)
}
