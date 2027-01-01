package piccolo

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

type preconnectTestConn struct {
	*pipeFrameConn
	closed atomic.Int32
}

func (c *preconnectTestConn) Close() error {
	c.closed.Add(1)
	return c.pipeFrameConn.Close()
}

type preconnectConnector struct {
	fn func(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error)
}

func (c preconnectConnector) Connect(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
	return c.fn(ctx, target)
}

func attachEchoServer(t *testing.T, srvConn ReliableConn) {
	t.Helper()
	go func() {
		defer srvConn.Close()
		frame, err := srvConn.ReadFrame(context.Background(), make([]byte, 4096))
		if err != nil || len(frame) == 0 {
			return
		}
		att := &piccolopb.Attached{
			SessionId:         "s-preconn",
			SelfParticipantId: 1,
			Epoch:             1,
		}
		buf, err := MarshalTypedFrame(FrameAttached, att)
		if err != nil {
			return
		}
		_ = srvConn.WriteFrame(context.Background(), buf)
	}()
}

func TestPreconnectWarmAdoptionAndCoalescing(t *testing.T) {
	var dials atomic.Int32
	gate := make(chan struct{})
	conn := preconnectConnector{
		fn: func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			cli, srv := newPipePair()
			attachEchoServer(t, srv)
			return &preconnectTestConn{pipeFrameConn: cli}, nil, nil
		},
	}

	c := NewClient(ClientConfig{
		URL:       "wss://sfu.example.com/signal/v2",
		CallCID:   "default:preconn",
		Connector: conn,
		Tokens:    staticToken("tok"),
	})
	defer func() { _ = c.Leave(context.Background(), nil) }()

	// Warm adoption: preconnect completes before Join -> still only 1 dial.
	preDone := make(chan error, 1)
	go func() { preDone <- c.Preconnect(context.Background()) }()
	close(gate)
	if err := <-preDone; err != nil {
		t.Fatalf("Preconnect failed: %v", err)
	}
	if err := c.Join(context.Background()); err != nil {
		t.Fatalf("Join failed: %v", err)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("expected 1 dial for warm adoption, got %d", got)
	}
}

func TestPreconnectInFlightCoalescesWithJoin(t *testing.T) {
	var dials atomic.Int32
	entered := make(chan struct{}, 2)
	gate := make(chan struct{})
	conn := preconnectConnector{
		fn: func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			entered <- struct{}{}
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			cli, srv := newPipePair()
			attachEchoServer(t, srv)
			return &preconnectTestConn{pipeFrameConn: cli}, nil, nil
		},
	}

	c := NewClient(ClientConfig{
		URL:       "wss://sfu.example.com/signal/v2",
		CallCID:   "default:coalesce",
		Connector: conn,
		Tokens:    staticToken("tok"),
	})
	defer func() { _ = c.Leave(context.Background(), nil) }()

	preErr := make(chan error, 1)
	go func() { preErr <- c.Preconnect(context.Background()) }()
	<-entered

	joinErr := make(chan error, 1)
	go func() { joinErr <- c.Join(context.Background()) }()
	deadline := time.Now().Add(2 * time.Second)
	for c.State() != StateConnecting && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(gate)

	if err := <-preErr; err != nil {
		t.Fatalf("Preconnect failed: %v", err)
	}
	if err := <-joinErr; err != nil {
		t.Fatalf("Join failed: %v", err)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("expected 1 dial for in-flight coalescing, got %d", got)
	}
}

func TestPreconnectFailureNetworkChangeAndCloseCleanup(t *testing.T) {
	var dials atomic.Int32
	var warmConn atomic.Pointer[preconnectTestConn]
	failFirst := true
	conn := preconnectConnector{
		fn: func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			n := dials.Add(1)
			if failFirst && n == 1 {
				return nil, nil, errors.New("temporary failure")
			}
			cli, srv := newPipePair()
			tc := &preconnectTestConn{pipeFrameConn: cli}
			warmConn.Store(tc)
			attachEchoServer(t, srv)
			return tc, nil, nil
		},
	}

	c := NewClient(ClientConfig{
		URL:       "wss://sfu.example.com/signal/v2",
		CallCID:   "default:fail",
		Connector: conn,
		Tokens:    staticToken("tok"),
	})
	if err := c.Preconnect(context.Background()); err == nil {
		t.Fatal("expected preconnect error on dial 1")
	}
	if err := c.Join(context.Background()); err != nil {
		t.Fatalf("Join should fall back cleanly after failed preconnect: %v", err)
	}
	// Preconnect while non-idle is a no-op.
	if err := c.Preconnect(context.Background()); err != nil {
		t.Fatalf("expected no-op preconnect while attached, got %v", err)
	}
	_ = c.Leave(context.Background(), nil)
	if err := c.Preconnect(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Leave, got %v", err)
	}

	// NetworkChanged while idle invalidates and closes the warm link.
	failFirst = false
	dials.Store(0)
	warmConn.Store(nil)
	c2 := NewClient(ClientConfig{
		URL:       "wss://sfu.example.com/signal/v2",
		CallCID:   "default:netchange",
		Connector: conn,
		Tokens:    staticToken("tok"),
	})
	if err := c2.Preconnect(context.Background()); err != nil {
		t.Fatalf("Preconnect failed: %v", err)
	}
	tc := warmConn.Load()
	if tc == nil {
		t.Fatal("expected warm connection")
	}
	if err := c2.NetworkChanged(context.Background()); err != nil {
		t.Fatalf("NetworkChanged failed: %v", err)
	}
	if tc.closed.Load() == 0 {
		t.Fatal("expected NetworkChanged while idle to close warm preconnect connection")
	}

	// Closing an idle client with a warm preconnect closes that link.
	warmConn.Store(nil)
	if err := c2.Preconnect(context.Background()); err != nil {
		t.Fatalf("second Preconnect failed: %v", err)
	}
	tc2 := warmConn.Load()
	if tc2 == nil {
		t.Fatal("expected second warm connection")
	}
	_ = c2.Leave(context.Background(), nil)
	if tc2.closed.Load() == 0 {
		t.Fatal("expected Leave() to close warm preconnect connection")
	}
}

func TestPreconnectHungDialBoundedAndClearedOnJoinContextCancel(t *testing.T) {
	var dials atomic.Int32
	dialCancelled := make(chan struct{}, 1)
	entered := make(chan struct{}, 1)
	conn := preconnectConnector{
		fn: func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			n := dials.Add(1)
			if n == 1 {
				entered <- struct{}{}
				<-ctx.Done()
				dialCancelled <- struct{}{}
				return nil, nil, ctx.Err()
			}
			cli, srv := newPipePair()
			attachEchoServer(t, srv)
			return &preconnectTestConn{pipeFrameConn: cli}, nil, nil
		},
	}

	c := NewClient(ClientConfig{
		URL:       "wss://sfu.example.com/signal/v2",
		CallCID:   "default:hung",
		Connector: conn,
		Tokens:    staticToken("tok"),
	})
	defer func() { _ = c.Leave(context.Background(), nil) }()

	preCtx, preCancel := context.WithCancel(context.Background())
	defer preCancel()
	go func() { _ = c.Preconnect(preCtx) }()
	<-entered

	// Cancel Join while preconnect is still dialing: must cancel the hung slot.
	jCtx, jCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer jCancel()
	if err := c.Join(jCtx); err == nil {
		t.Fatal("expected Join to fail on expired context")
	}
	select {
	case <-dialCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected hung preconnect dial to be cancelled when Join context ended")
	}
}
