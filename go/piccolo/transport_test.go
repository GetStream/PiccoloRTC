package piccolo

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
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

func TestQUICStreamConnWriteFrameCancelBehavior(t *testing.T) {
	t.Run("mid_write_cancel_latches_err", func(t *testing.T) {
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

		// Saturate stream send flow control directly on cliStream so cliFC starts
		// clean (no latched writeErr) and blocks immediately on WriteFrame.
		filler := bytes.Repeat([]byte{0x5a}, 64*1024)
		for {
			_ = cliStream.SetWriteDeadline(time.Now().Add(30 * time.Millisecond))
			_, wErr := cliStream.Write(filler)
			if wErr != nil {
				var nErr net.Error
				require.ErrorAs(t, wErr, &nErr)
				require.True(t, nErr.Timeout(), "expected flow-control timeout, got %v", wErr)
				break
			}
		}
		_ = cliStream.SetWriteDeadline(time.Time{})
		srvStream := <-srvStreamCh
		defer func() { _ = srvStream.Close() }()

		cliFC := NewQUICStreamConn(cliQC, cliStream, nil, nil)
		defer func() { _ = cliFC.Close() }()

		wCtx, cancel := context.WithCancel(context.Background())
		cancelTimer := time.AfterFunc(25*time.Millisecond, cancel)
		defer cancelTimer.Stop()

		errCh := make(chan error, 1)
		go func() {
			errCh <- cliFC.WriteFrame(wCtx, filler)
		}()
		require.ErrorIs(t, <-errCh, context.Canceled)

		// Because WriteFrame entered the stream before canceling, writeErr is latched
		// so subsequent writes cannot corrupt the stream with a partial frame.
		require.ErrorIs(t, cliFC.WriteFrame(context.Background(), []byte("after")), context.Canceled)
	})

	t.Run("write_returning_nil_on_cancel_clears_deadline", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var mu sync.Mutex
		var deadlines []time.Time
		expired := make(chan struct{})
		entered, err := withWriteDeadline(ctx, func(dl time.Time) error {
			mu.Lock()
			deadlines = append(deadlines, dl)
			mu.Unlock()
			if dl.Equal(time.Unix(1, 0)) {
				close(expired)
			}
			return nil
		}, func() error {
			cancel()
			<-expired
			return nil
		})
		require.True(t, entered)
		require.NoError(t, err)
		mu.Lock()
		require.NotEmpty(t, deadlines)
		require.True(t, deadlines[len(deadlines)-1].IsZero(), "deadline must be cleared after err==nil && !stopped")
		mu.Unlock()
	})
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

type closeTrackConn struct {
	ReliableConn
	closed atomic.Bool
}

func (c *closeTrackConn) Close() error {
	c.closed.Store(true)
	return nil
}

func TestRaceQUICTCPPreferenceAndFallback(t *testing.T) {
	t.Run("quic_wins_over_faster_held_tcp", func(t *testing.T) {
		qConn := &closeTrackConn{}
		tConn := &closeTrackConn{}
		start := time.Now()
		fc, _, ok := raceQUICTCP(
			context.Background(),
			60*time.Millisecond,
			350*time.Millisecond,
			time.Second,
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				time.Sleep(180 * time.Millisecond)
				return qConn, nil, nil
			},
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				time.Sleep(10 * time.Millisecond)
				return tConn, nil, nil
			},
		)
		require.True(t, ok)
		require.Same(t, qConn, fc)
		require.True(t, tConn.closed.Load(), "held TCP conn must be closed when QUIC wins")
		require.Less(t, time.Since(start), 300*time.Millisecond)
	})

	t.Run("held_tcp_promotes_at_prefer_hold_when_quic_hangs", func(t *testing.T) {
		tConn := &closeTrackConn{}
		start := time.Now()
		fc, _, ok := raceQUICTCP(
			context.Background(),
			50*time.Millisecond,
			220*time.Millisecond,
			time.Second,
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				<-ctx.Done()
				return nil, nil, ctx.Err()
			},
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				time.Sleep(10 * time.Millisecond)
				return tConn, nil, nil
			},
		)
		require.True(t, ok)
		require.Same(t, tConn, fc)
		require.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond)
		require.Less(t, time.Since(start), 600*time.Millisecond)
	})

	t.Run("held_tcp_promotes_immediately_on_quic_error", func(t *testing.T) {
		tConn := &closeTrackConn{}
		start := time.Now()
		fc, _, ok := raceQUICTCP(
			context.Background(),
			40*time.Millisecond,
			500*time.Millisecond,
			time.Second,
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				time.Sleep(120 * time.Millisecond)
				return nil, nil, errors.New("quic unreachable")
			},
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				time.Sleep(10 * time.Millisecond)
				return tConn, nil, nil
			},
		)
		require.True(t, ok)
		require.Same(t, tConn, fc)
		require.Less(t, time.Since(start), 350*time.Millisecond)
	})

	t.Run("fast_quic_error_starts_tcp_without_stagger", func(t *testing.T) {
		tConn := &closeTrackConn{}
		start := time.Now()
		fc, _, ok := raceQUICTCP(
			context.Background(),
			600*time.Millisecond,
			1800*time.Millisecond,
			time.Second,
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				return nil, nil, errors.New("connection refused")
			},
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				return tConn, nil, nil
			},
		)
		require.True(t, ok)
		require.Same(t, tConn, fc)
		require.Less(t, time.Since(start), 200*time.Millisecond)
	})

	t.Run("concurrent_quic_and_tcp_win_closes_loser", func(t *testing.T) {
		qConn := &closeTrackConn{}
		tConn := &closeTrackConn{}
		readyCh := make(chan struct{}, 2)
		startCh := make(chan struct{})
		go func() {
			<-readyCh
			<-readyCh
			close(startCh)
		}()
		fc, _, ok := raceQUICTCP(
			context.Background(),
			0,
			50*time.Millisecond,
			time.Second,
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				readyCh <- struct{}{}
				<-startCh
				return qConn, nil, nil
			},
			func(ctx context.Context) (ReliableConn, *quicmedia.Conn, error) {
				readyCh <- struct{}{}
				<-startCh
				return tConn, nil, nil
			},
		)
		require.True(t, ok)
		if fc == qConn {
			require.False(t, qConn.closed.Load())
			require.Eventually(t, tConn.closed.Load, time.Second, 5*time.Millisecond)
		} else {
			require.Same(t, tConn, fc)
			require.False(t, tConn.closed.Load())
			require.Eventually(t, qConn.closed.Load, time.Second, 5*time.Millisecond)
		}
	})
}

func bindSharedLoopbackPort(t *testing.T) (*net.UDPConn, net.Listener) {
	t.Helper()
	for range 16 {
		udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		port := udp.LocalAddr().(*net.UDPAddr).Port
		tcp, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", intToStr(port)))
		if err == nil {
			return udp, tcp
		}
		_ = udp.Close()
	}
	t.Fatal("failed to bind matching UDP and TCP loopback port")
	return nil, nil
}

func intToStr(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

func TestDefaultConnectorPrefersQUICOnInitialPacketLossAndFallsBackOnBlackhole(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)

	t.Run("prefers_quic_on_burst_initial_packet_loss", func(t *testing.T) {
		qln, err := quic.ListenAddr("127.0.0.1:0", CloneTLS(srvTLS, ALPN), &quic.Config{EnableDatagrams: true})
		require.NoError(t, err)
		defer qln.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		go func() {
			c, aErr := qln.Accept(ctx)
			if aErr == nil {
				_, _ = c.AcceptStream(ctx)
			}
		}()

		frontUDP, tcpLn := bindSharedLoopbackPort(t)
		defer frontUDP.Close()
		defer tcpLn.Close()
		tln := tls.NewListener(tcpLn, CloneTLS(srvTLS, ALPN))
		go func() {
			for {
				c, aErr := tln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					if tc, ok := conn.(*tls.Conn); ok {
						_ = tc.Handshake()
					}
					<-ctx.Done()
				}(c)
			}
		}()

		backUDP, err := net.DialUDP("udp4", nil, qln.Addr().(*net.UDPAddr))
		require.NoError(t, err)
		defer backUDP.Close()

		var (
			mu         sync.Mutex
			clientAddr *net.UDPAddr
			c2sSeen    int
		)
		go func() {
			buf := make([]byte, 2048)
			for {
				n, src, rErr := frontUDP.ReadFromUDP(buf)
				if rErr != nil {
					return
				}
				mu.Lock()
				clientAddr = src
				c2sSeen++
				drop := c2sSeen <= 3
				mu.Unlock()
				if drop {
					continue
				}
				pkt := append([]byte(nil), buf[:n]...)
				go func() {
					time.Sleep(20 * time.Millisecond)
					_, _ = backUDP.Write(pkt)
				}()
			}
		}()
		go func() {
			buf := make([]byte, 2048)
			for {
				n, rErr := backUDP.Read(buf)
				if rErr != nil {
					return
				}
				mu.Lock()
				dst := clientAddr
				mu.Unlock()
				if dst == nil {
					continue
				}
				pkt := append([]byte(nil), buf[:n]...)
				go func() {
					time.Sleep(20 * time.Millisecond)
					_, _ = frontUDP.WriteToUDP(pkt, dst)
				}()
			}
		}()

		fc, mc, err := (DefaultConnector{TLS: cliTLS}).Connect(ctx, tcpLn.Addr().String())
		require.NoError(t, err)
		defer func() { (&clientLink{fc: fc, media: mc}).closeAll() }()
		_, isQUIC := fc.(interface{ UnwrapQUIC() *quic.Conn })
		require.True(t, isQUIC, "expected QUIC connection after burst initial packet loss, got %T", fc)
		require.NotNil(t, mc)
		mu.Lock()
		seen := c2sSeen
		mu.Unlock()
		require.GreaterOrEqual(t, seen, 4, "expected client to retransmit past three dropped initial packets")
	})

	t.Run("falls_back_to_tcp_when_udp_blackholed", func(t *testing.T) {
		frontUDP, tcpLn := bindSharedLoopbackPort(t)
		defer frontUDP.Close()
		defer tcpLn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		tln := tls.NewListener(tcpLn, CloneTLS(srvTLS, ALPN))
		go func() {
			c, aErr := tln.Accept()
			if aErr != nil {
				return
			}
			defer c.Close()
			if tc, ok := c.(*tls.Conn); ok {
				_ = tc.Handshake()
			}
			<-ctx.Done()
		}()

		start := time.Now()
		fc, mc, err := (DefaultConnector{TLS: cliTLS}).Connect(ctx, tcpLn.Addr().String())
		require.NoError(t, err)
		defer func() { (&clientLink{fc: fc, media: mc}).closeAll() }()
		_, isQUIC := fc.(interface{ UnwrapQUIC() *quic.Conn })
		require.False(t, isQUIC, "expected TCP fallback when UDP is blackholed")
		require.Less(t, time.Since(start), 3500*time.Millisecond)
	})
}

func TestLookupIPAddrHedged(t *testing.T) {
	want := []net.IPAddr{{IP: net.IPv4(127, 0, 0, 1)}}

	t.Run("recovers_from_stalled_primary_lookup", func(t *testing.T) {
		var calls atomic.Int32
		start := time.Now()
		ips, err := lookupIPAddrHedged(context.Background(), 40*time.Millisecond, func(ctx context.Context) ([]net.IPAddr, error) {
			if calls.Add(1) == 1 {
				select {
				case <-time.After(5 * time.Second):
					return nil, errors.New("primary timeout")
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			time.Sleep(10 * time.Millisecond)
			return want, nil
		})
		require.NoError(t, err)
		require.Equal(t, want, ips)
		require.Equal(t, int32(2), calls.Load())
		require.Less(t, time.Since(start), 500*time.Millisecond)
	})

	t.Run("does_not_start_second_when_primary_fast", func(t *testing.T) {
		var calls atomic.Int32
		ips, err := lookupIPAddrHedged(context.Background(), 200*time.Millisecond, func(ctx context.Context) ([]net.IPAddr, error) {
			calls.Add(1)
			return want, nil
		})
		require.NoError(t, err)
		require.Equal(t, want, ips)
		require.Equal(t, int32(1), calls.Load())
	})
}
