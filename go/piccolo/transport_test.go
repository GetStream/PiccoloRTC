package piccolo

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

type failOnceConn struct {
	net.Conn
	mu     sync.Mutex
	writes int
	err    error
}

func (f *failOnceConn) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.writes == 1 {
		return len(p) / 2, f.err
	}
	return len(p), nil
}

func TestPartialWritePoisonsWSTransport(t *testing.T) {
	cNet, sNet := net.Pipe()
	defer sNet.Close()
	boom := errors.New("partial payload timeout")
	fc := &failOnceConn{Conn: cNet, err: boom}
	wsConn := NewGobwasWSConn(fc, bufio.NewReader(fc))
	defer wsConn.Close()

	err := wsConn.WriteFrame(context.Background(), []byte("hello-world-frame"))
	require.ErrorIs(t, err, boom)

	// Subsequent WriteFrame MUST return the latched writeErr without writing to fc again.
	err2 := wsConn.WriteFrame(context.Background(), []byte("second-frame"))
	require.ErrorIs(t, err2, boom)
	fc.mu.Lock()
	require.Equal(t, 1, fc.writes)
	fc.mu.Unlock()
}

func TestWSControlFrameWindowRateLimit(t *testing.T) {
	cNet, sNet := net.Pipe()
	defer sNet.Close()
	wsConn := NewGobwasWSConn(cNet, bufio.NewReader(cNet))
	defer wsConn.Close()

	// Drain client Pong frames.
	go func() {
		_, _ = io.Copy(io.Discard, sNet)
	}()

	// Interleave Ping + binary frames so consecutive control count stays 1,
	// while total control frames in 1s exceed maxControlFramesPerWindow (64).
	done := make(chan error, 1)
	go func() {
		var buf []byte
		for {
			b, err := wsConn.ReadFrame(context.Background(), buf[:0])
			if err != nil {
				done <- err
				return
			}
			buf = b
		}
	}()

	go func() {
		_ = sNet.SetWriteDeadline(time.Now().Add(2 * time.Second))
		for i := range maxControlFramesPerWindow + 2 {
			if err := ws.WriteHeader(sNet, ws.Header{Fin: true, OpCode: ws.OpPing, Length: 0}); err != nil {
				return
			}
			if i < maxControlFramesPerWindow {
				if err := wsutil.WriteServerBinary(sNet, []byte{0x01}); err != nil {
					return
				}
			}
		}
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "control frame rate exceeded")
	case <-time.After(2 * time.Second):
		t.Fatal("expected WS control frame rate limit error")
	}
}

func TestGobwasWSReadFrameFragmentedReassembly(t *testing.T) {
	cliNet, srvNet := net.Pipe()
	defer func() { _ = cliNet.Close() }()
	defer func() { _ = srvNet.Close() }()

	fc := NewGobwasWSConn(cliNet, nil)

	// Send fragmented binary message: "hel" (!fin), interleaved Ping("p"), "lo " (cont !fin), "world" (cont fin).
	go func() {
		_ = ws.WriteFrame(srvNet, ws.Frame{
			Header:  ws.Header{Fin: false, OpCode: ws.OpBinary, Length: 3},
			Payload: []byte("hel"),
		})
		_ = ws.WriteFrame(srvNet, ws.Frame{
			Header:  ws.Header{Fin: true, OpCode: ws.OpPing, Length: 1},
			Payload: []byte("p"),
		})
		_ = ws.WriteFrame(srvNet, ws.Frame{
			Header:  ws.Header{Fin: false, OpCode: ws.OpContinuation, Length: 3},
			Payload: []byte("lo "),
		})
		_ = ws.WriteFrame(srvNet, ws.Frame{
			Header:  ws.Header{Fin: true, OpCode: ws.OpContinuation, Length: 5},
			Payload: []byte("world"),
		})
	}()

	// Drain client's automatic Pong response so net.Pipe write doesn't block.
	pongCh := make(chan ws.Frame, 1)
	go func() {
		fr, _ := ws.ReadFrame(srvNet)
		pongCh <- fr
	}()

	got, err := fc.ReadFrame(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, []byte("hello world"), got)
	pong := ws.UnmaskFrame(<-pongCh)
	require.Equal(t, ws.OpPong, pong.Header.OpCode)
	require.Equal(t, []byte("p"), pong.Payload)

	// Cumulative > MaxMessageBytes must fail.
	go func() {
		half := make([]byte, MaxMessageBytes/2+1)
		_ = ws.WriteFrame(srvNet, ws.Frame{
			Header:  ws.Header{Fin: false, OpCode: ws.OpBinary, Length: int64(len(half))},
			Payload: half,
		})
		_ = ws.WriteFrame(srvNet, ws.Frame{
			Header:  ws.Header{Fin: true, OpCode: ws.OpContinuation, Length: int64(len(half))},
			Payload: half,
		})
	}()
	_, err = fc.ReadFrame(context.Background(), nil)
	require.Error(t, err)
}

func TestInterleaveUDPAddrsAndQUICGracefulClose(t *testing.T) {
	ips := []net.IPAddr{
		{IP: net.ParseIP("192.0.2.1")},
		{IP: net.ParseIP("192.0.2.2")},
		{IP: net.ParseIP("2001:db8::1")},
		{IP: net.ParseIP("2001:db8::2")},
		{IP: net.ParseIP("2001:db8::3")},
	}
	got := interleaveUDPAddrs(ips, 4433)
	require.Len(t, got, 4)
	require.Equal(t, "2001:db8::1", got[0].IP.String())
	require.Equal(t, "192.0.2.1", got[1].IP.String())
	require.Equal(t, "2001:db8::2", got[2].IP.String())
	require.Equal(t, "192.0.2.2", got[3].IP.String())

	// Verify graceful FIN-first close delivers a final frame written right before Close().
	srvQC, cliQC := newTestQUICPair(t)
	srvStreamCh := make(chan *quic.Stream, 1)
	go func() {
		st, err := srvQC.AcceptStream(context.Background())
		if err == nil {
			srvStreamCh <- st
		}
	}()
	cliStream, err := cliQC.OpenStreamSync(context.Background())
	require.NoError(t, err)

	cliFC := NewQUICStreamConn(cliQC, cliStream, nil, nil)
	payload := append([]byte{FrameClientClose}, bytes.Repeat([]byte{0x08}, 4)...)
	require.NoError(t, cliFC.WriteFrame(context.Background(), payload))
	require.NoError(t, cliFC.Close())

	srvStream := <-srvStreamCh
	srvFC := NewQUICStreamConn(srvQC, srvStream, nil, nil)
	gotFrame, err := srvFC.ReadFrame(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, payload, gotFrame)
	_ = srvFC.Close()
}

func TestGobwasWSRejectsExcessFragmentsAndEmptyContinuation(t *testing.T) {
	t.Run("empty_non_final_continuation", func(t *testing.T) {
		cliNet, srvNet := net.Pipe()
		defer func() { _ = cliNet.Close() }()
		defer func() { _ = srvNet.Close() }()

		fc := NewGobwasWSConn(cliNet, nil)
		go func() {
			_ = ws.WriteFrame(srvNet, ws.Frame{
				Header:  ws.Header{Fin: false, OpCode: ws.OpBinary, Length: 1},
				Payload: []byte("a"),
			})
			_ = ws.WriteFrame(srvNet, ws.Frame{
				Header: ws.Header{Fin: false, OpCode: ws.OpContinuation, Length: 0},
			})
		}()
		_, err := fc.ReadFrame(context.Background(), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "empty non-final")
	})

	t.Run("too_many_continuations", func(t *testing.T) {
		cliNet, srvNet := net.Pipe()
		defer func() { _ = cliNet.Close() }()
		defer func() { _ = srvNet.Close() }()

		fc := NewGobwasWSConn(cliNet, nil)
		go func() {
			_ = ws.WriteFrame(srvNet, ws.Frame{
				Header:  ws.Header{Fin: false, OpCode: ws.OpBinary, Length: 1},
				Payload: []byte("a"),
			})
			for range maxWSFragments + 1 {
				if err := ws.WriteFrame(srvNet, ws.Frame{
					Header:  ws.Header{Fin: false, OpCode: ws.OpContinuation, Length: 1},
					Payload: []byte("b"),
				}); err != nil {
					return
				}
			}
			_ = ws.WriteFrame(srvNet, ws.Frame{
				Header:  ws.Header{Fin: true, OpCode: ws.OpContinuation, Length: 1},
				Payload: []byte("c"),
			})
		}()
		_, err := fc.ReadFrame(context.Background(), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "too many ws fragments")
	})
}

func TestGobwasWSAllowsManyPongsWhileLimitingOtherControls(t *testing.T) {
	t.Run("consecutive_pongs_allowed", func(t *testing.T) {
		cliNet, srvNet := net.Pipe()
		defer func() { _ = cliNet.Close() }()
		defer func() { _ = srvNet.Close() }()

		fc := NewGobwasWSConn(cliNet, nil)
		go func() {
			_ = srvNet.SetWriteDeadline(time.Now().Add(2 * time.Second))
			for range maxConsecutiveControlFrames + 10 {
				if err := ws.WriteFrame(srvNet, ws.Frame{
					Header:  ws.Header{Fin: true, OpCode: ws.OpPong, Length: 2},
					Payload: []byte("ok"),
				}); err != nil {
					return
				}
			}
			_ = wsutil.WriteServerBinary(srvNet, []byte("done"))
		}()

		got, err := fc.ReadFrame(context.Background(), nil)
		require.NoError(t, err)
		require.Equal(t, []byte("done"), got)
	})

	t.Run("consecutive_pings_rejected", func(t *testing.T) {
		cliNet, srvNet := net.Pipe()
		defer func() { _ = cliNet.Close() }()
		defer func() { _ = srvNet.Close() }()

		fc := NewGobwasWSConn(cliNet, nil)
		go func() {
			_, _ = io.Copy(io.Discard, srvNet)
		}()
		go func() {
			_ = srvNet.SetWriteDeadline(time.Now().Add(2 * time.Second))
			for range maxConsecutiveControlFrames + 2 {
				if err := ws.WriteFrame(srvNet, ws.Frame{
					Header: ws.Header{Fin: true, OpCode: ws.OpPing, Length: 0},
				}); err != nil {
					return
				}
			}
		}()

		_, err := fc.ReadFrame(context.Background(), nil)
		require.ErrorContains(t, err, "too many consecutive ws control frames")
	})

	t.Run("server_pongs_allowed", func(t *testing.T) {
		cliNet, srvNet := net.Pipe()
		defer func() { _ = cliNet.Close() }()
		defer func() { _ = srvNet.Close() }()

		fc := NewGobwasWSServerConn(srvNet, nil)
		go func() {
			_ = cliNet.SetWriteDeadline(time.Now().Add(2 * time.Second))
			for range maxConsecutiveControlFrames + 10 {
				if err := wsutil.WriteClientMessage(cliNet, ws.OpPong, []byte("ok")); err != nil {
					return
				}
			}
			_ = wsutil.WriteClientBinary(cliNet, []byte("done"))
		}()

		got, err := fc.ReadFrame(context.Background(), nil)
		require.NoError(t, err)
		require.Equal(t, []byte("done"), got)
	})

	t.Run("fragmented_pongs_rejected", func(t *testing.T) {
		cliNet, srvNet := net.Pipe()
		defer func() { _ = cliNet.Close() }()
		defer func() { _ = srvNet.Close() }()

		fc := NewGobwasWSServerConn(srvNet, nil)
		go func() {
			_ = cliNet.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_ = ws.WriteFrame(cliNet, ws.MaskFrame(ws.Frame{
				Header:  ws.Header{Fin: false, OpCode: ws.OpBinary, Length: 1},
				Payload: []byte("a"),
			}))
			for range maxConsecutiveControlFrames + 2 {
				if err := wsutil.WriteClientMessage(cliNet, ws.OpPong, []byte("ok")); err != nil {
					return
				}
			}
		}()

		_, err := fc.ReadFrame(context.Background(), nil)
		require.ErrorContains(t, err, "too many consecutive ws control frames")
	})
}

func TestVarintFrameShortWrite(t *testing.T) {
	require.ErrorIs(t, WriteVarintFrame(&failOnceConn{}, []byte("payload")), io.ErrShortWrite)
}
