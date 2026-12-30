package piccolo

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

type tunnelTestSink struct {
	mu    sync.Mutex
	rtps  [][]byte
	rtcps [][]rtcp.Packet
	stats []quicmedia.StatsSnapshot
}

func (s *tunnelTestSink) OnRTP(pkt []byte) {
	s.mu.Lock()
	s.rtps = append(s.rtps, append([]byte(nil), pkt...))
	s.mu.Unlock()
}

func (s *tunnelTestSink) OnRTCP(pkts []rtcp.Packet) {
	s.mu.Lock()
	s.rtcps = append(s.rtcps, pkts)
	s.mu.Unlock()
}

func (s *tunnelTestSink) OnStats(snap quicmedia.StatsSnapshot) {
	s.mu.Lock()
	s.stats = append(s.stats, snap)
	s.mu.Unlock()
}

func (s *tunnelTestSink) counts() (int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.rtps), len(s.rtcps), len(s.stats)
}

func tunnelTestTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{ALPN, "http/1.1"},
	}, &tls.Config{
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS13,
	}
}

type gobwasServerWSConn struct {
	conn net.Conn
	br   *bufio.Reader
	mu   sync.Mutex
}

func (c *gobwasServerWSConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	return WithReadDeadline(ctx, c.conn.SetReadDeadline, func() { _ = c.conn.SetReadDeadline(time.Time{}) }, func() ([]byte, error) {
		rw := struct {
			io.Reader
			io.Writer
		}{c.br, c.conn}
		b, op, err := wsutil.ReadClientData(rw)
		if err != nil {
			return nil, err
		}
		if op != ws.OpBinary {
			return nil, ErrInvalid
		}
		out := append(dst[:0], b...)
		return out, nil
	})
}

func (c *gobwasServerWSConn) WriteFrame(ctx context.Context, frame []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if dl, ok := ctx.Deadline(); ok {
		_ = c.conn.SetWriteDeadline(dl)
	}
	return wsutil.WriteServerBinary(c.conn, frame)
}

func (c *gobwasServerWSConn) Close() error { return c.conn.Close() }

func startTunnelEchoPeer(t *testing.T, raw ReliableConn, sendReserved bool) (func(), *tunnelTestSink) {
	t.Helper()
	srvFC, srvMC := WrapMediaTunnel(context.Background(), raw)
	srvSink := &tunnelTestSink{}
	srvMC.SetSink(srvSink, 1)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = srvFC.Close() }()
		var buf []byte
		for {
			b, err := srvFC.ReadFrame(ctx, buf[:0])
			if err != nil {
				return
			}
			buf = b
			req, err := testUnmarshalRequest(b)
			if err != nil {
				continue
			}
			switch {
			case req.Attach != nil:
				att := &testSfuEvent{Attached: &piccolopb.Attached{
					SessionId:   "sess-1",
					Epoch:       1,
					ResumeToken: []byte("res-1"),
				}}
				out, err := testMarshalEvent(att)
				if err != nil {
					return
				}
				if err := srvFC.WriteFrame(ctx, out); err != nil {
					return
				}
				if sendReserved {
					// Inject reserved flow IDs 0x04..0x07 directly into inner conn.
					for flow := byte(0x04); flow <= 0x07; flow++ {
						_ = raw.WriteFrame(ctx, []byte{flow, 0x01, 0x02, 0x03})
					}
					// Also inject a reserved 0x03 frame with non-proto bytes (ignored cleanly by clientMediaBridge).
					_ = raw.WriteFrame(ctx, []byte{0x03, 0xff, 0xff})
				}
			case req.Close != nil:
				return
			}
		}
	}()

	// Helper to mirror inbound server media back to the client.
	mirror := &mirrorTunnelSink{target: srvSink, mc: srvMC}
	srvMC.SetSink(mirror, 1)

	return func() {
		cancel()
		_ = srvFC.Close()
		<-done
	}, srvSink
}

type mirrorTunnelSink struct {
	target *tunnelTestSink
	mc     *quicmedia.Conn
}

func (m *mirrorTunnelSink) OnRTP(pkt []byte) {
	m.target.OnRTP(pkt)
	m.mc.SendRTP(pkt)
}

func (m *mirrorTunnelSink) OnRTCP(pkts []rtcp.Packet) {
	m.target.OnRTCP(pkts)
	if raw, err := rtcp.Marshal(pkts); err == nil {
		m.mc.SendRTCP(raw)
	}
}

func (m *mirrorTunnelSink) OnStats(snap quicmedia.StatsSnapshot) {
	m.target.OnStats(snap)
	_ = m.mc.SendStats(snap.Report)
}

func TestMediaTunnelLoopbackTCPAndWSS(t *testing.T) {
	srvTLS, cliTLS := tunnelTestTLS(t)

	for _, mode := range []string{"tcp", "wss"} {
		t.Run(mode, func(t *testing.T) {
			beforeG := runtime.NumGoroutine()

			wsTLS := srvTLS.Clone()
			wsTLS.NextProtos = []string{"http/1.1"}
			lnTLS := srvTLS
			if mode == "wss" {
				lnTLS = wsTLS
			}
			ln, err := tls.Listen("tcp", "127.0.0.1:0", lnTLS)
			require.NoError(t, err)
			defer func() { _ = ln.Close() }()

			var stopPeer atomic.Pointer[func()]
			var peerReady sync.WaitGroup
			peerReady.Add(1)

			if mode == "tcp" {
				go func() {
					defer peerReady.Done()
					c, aErr := ln.Accept()
					if aErr != nil {
						return
					}
					tc := c.(*tls.Conn)
					if hErr := tc.Handshake(); hErr != nil {
						_ = tc.Close()
						return
					}
					stop, _ := startTunnelEchoPeer(t, NewTCPConn(tc), true)
					stopPeer.Store(&stop)
				}()
			} else {
				mux := http.NewServeMux()
				mux.HandleFunc("/signal/v2", func(w http.ResponseWriter, r *http.Request) {
					conn, _, _, uErr := ws.UpgradeHTTP(r, w)
					if uErr != nil {
						return
					}
					stop, _ := startTunnelEchoPeer(t, &gobwasServerWSConn{conn: conn, br: bufio.NewReader(conn)}, true)
					stopPeer.Store(&stop)
					peerReady.Done()
				})
				srv := &http.Server{Handler: mux}
				go func() { _ = srv.Serve(ln) }()
				defer func() { _ = srv.Close() }()
			}

			target := ln.Addr().String()
			if mode == "wss" {
				target = "wss://" + ln.Addr().String() + "/signal/v2"
			}

			cliSink := &tunnelTestSink{}
			cli := NewClient(ClientConfig{
				URL:       target,
				Connector: DefaultConnector{TLS: cliTLS},
				Tokens:    staticToken("tok"),
			})
			cli.SetMediaSink(cliSink)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, cli.Join(ctx))
			peerReady.Wait()

			require.True(t, cli.MediaCapable())
			require.Equal(t, quicmedia.MaxRTPDatagram, cli.MaxDatagramSize())

			// Round-trip RTP, RTCP, and QST1 stats over the single tunneled connection.
			rtp := []byte{0x80, quicmedia.DefaultPayloadType, 0x00, 0x07, 0, 0, 0x03, 0xc0, 0x11, 0x22, 0x33, 0x44, 0xde, 0xad}
			require.True(t, cli.SendRTP(rtp))

			rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x11223344}})
			require.NoError(t, err)
			require.True(t, cli.SendRTCP(rr))

			require.NoError(t, cli.SendStats(quicmedia.StatsReport{
				Seq:    1,
				Tracks: []quicmedia.TrackRxStats{{TrackID: 3, PlayedMs: 200, BufferMs: 20}},
			}))

			require.Eventually(t, func() bool {
				r, c, s := cliSink.counts()
				return r == 1 && c == 1 && s == 1
			}, 3*time.Second, 10*time.Millisecond)

			cliSink.mu.Lock()
			require.Equal(t, rtp, cliSink.rtps[0])
			require.Equal(t, uint32(1), cliSink.stats[0].AttachmentGen)
			require.Equal(t, time.Duration(0), cliSink.stats[0].RTT)
			require.Equal(t, uint64(1), cliSink.stats[0].Report.Seq)
			cliSink.mu.Unlock()

			// Clean shutdown with zero leaked goroutines.
			require.NoError(t, cli.Leave(ctx, nil))
			if sp := stopPeer.Load(); sp != nil {
				(*sp)()
			}
			_ = ln.Close()
			require.Eventually(t, func() bool {
				return runtime.NumGoroutine() <= beforeG+2
			}, 3*time.Second, 20*time.Millisecond)
		})
	}
}

type blockingWriteReliableConn struct {
	writeStarted chan struct{}
	releaseWrite chan struct{}
	once         sync.Once
	mu           sync.Mutex
	written      [][]byte
	closed       atomic.Bool
	closeCh      chan struct{}
}

func newBlockingWriteReliableConn() *blockingWriteReliableConn {
	return &blockingWriteReliableConn{
		writeStarted: make(chan struct{}),
		releaseWrite: make(chan struct{}),
		closeCh:      make(chan struct{}),
	}
}

func (c *blockingWriteReliableConn) ReadFrame(context.Context, []byte) ([]byte, error) {
	<-c.closeCh
	return nil, io.EOF
}

func (c *blockingWriteReliableConn) WriteFrame(_ context.Context, frame []byte) error {
	c.once.Do(func() {
		close(c.writeStarted)
		select {
		case <-c.releaseWrite:
		case <-c.closeCh:
		}
	})
	if c.closed.Load() {
		return ErrClosed
	}
	c.mu.Lock()
	c.written = append(c.written, append([]byte(nil), frame...))
	c.mu.Unlock()
	return nil
}

func (c *blockingWriteReliableConn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		close(c.closeCh)
	}
	return nil
}

func TestMediaTunnelStrictSignalingPriorityAndBoundedDrop(t *testing.T) {
	inner := newBlockingWriteReliableConn()
	fc, mc := WrapMediaTunnel(context.Background(), inner)
	defer func() { _ = fc.Close() }()

	rtp := make([]byte, 12+16)
	rtp[0] = 0x80
	rtp[1] = quicmedia.DefaultPayloadType

	// First RTP enters inner.WriteFrame and blocks.
	require.True(t, mc.SendRTP(rtp))
	<-inner.writeStarted

	// Fill media queue beyond cap 64: fresh RTP evicts oldest queued RTP without blocking.
	queued := 0
	for range 100 {
		if mc.SendRTP(rtp) {
			queued++
		}
	}
	require.Equal(t, 100, queued)

	// Start signaling WriteFrame while media queue is saturated.
	sigFrame := []byte{0x0a, 0x01, 0x02} // proto3 field 1 bytes
	sigDone := make(chan error, 1)
	go func() {
		sigDone <- fc.WriteFrame(context.Background(), sigFrame)
	}()
	// Give the goroutine a brief moment to block on unbuffered sigCh.
	time.Sleep(15 * time.Millisecond)

	// Release first blocked write: signaling MUST preempt all 64 queued media frames.
	close(inner.releaseWrite)
	require.NoError(t, <-sigDone)

	require.Eventually(t, func() bool {
		inner.mu.Lock()
		defer inner.mu.Unlock()
		return len(inner.written) == 1+tunnelMediaQueueCap+1
	}, 2*time.Second, 10*time.Millisecond)

	inner.mu.Lock()
	require.Equal(t, byte(quicmedia.FlowRTP), inner.written[0][0])
	require.Equal(t, sigFrame, inner.written[1])
	for i := 2; i < len(inner.written); i++ {
		require.Equal(t, byte(quicmedia.FlowRTP), inner.written[i][0])
	}
	inner.mu.Unlock()
}

func TestMediaTunnelReservedFlowsIgnored(t *testing.T) {
	c1, c2 := newPipePair()
	defer func() { _ = c2.Close() }()
	fc, mc := WrapMediaTunnel(context.Background(), c1)
	defer func() { _ = fc.Close() }()

	sink := &tunnelTestSink{}
	mc.SetSink(sink, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go func() {
		for flow := byte(0x03); flow <= 0x07; flow++ {
			_ = c2.WriteFrame(ctx, []byte{flow, 0xaa, 0xbb})
		}
		ev := &testSfuEvent{
			CustomEvent: &CustomEvent{Name: "tunnel.ok", Data: []byte("9")},
		}
		b, _ := testMarshalEvent(ev)
		_ = c2.WriteFrame(ctx, b)
	}()

	got, err := fc.ReadFrame(ctx, nil)
	require.NoError(t, err)
	ev, err := testUnmarshalEvent(got)
	require.NoError(t, err)
	require.Equal(t, "tunnel.ok", ev.GetCustomEvent().Name)
}

func TestMediaTunnelCloseNeverDeadlocksWithBlockedWriter(t *testing.T) {
	inner := newBlockingWriteReliableConn()
	fc, mc := WrapMediaTunnel(context.Background(), inner)

	rtp := make([]byte, 12+16)
	rtp[0] = 0x80
	rtp[1] = quicmedia.DefaultPayloadType
	require.True(t, mc.SendRTP(rtp))
	<-inner.writeStarted

	writeDone := make(chan error, 1)
	go func() {
		writeDone <- fc.WriteFrame(context.Background(), []byte{0x0a, 0x01})
	}()

	// Close must unblock the blocked inner.WriteFrame and concurrent signaling WriteFrame without deadlock.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- fc.Close()
	}()

	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close deadlocked")
	}
	select {
	case err := <-writeDone:
		require.ErrorIs(t, err, ErrClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("WriteFrame did not unblock on Close")
	}
	mc.Wait()
}

func TestMediaTunnelHandoverQUICToTCPAndBack(t *testing.T) {
	srvTLS, cliTLS := tunnelTestTLS(t)

	// Start a real QUIC listener.
	qLn, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer func() { _ = qLn.Close() }()

	// Start a real TLS/TCP listener.
	tLn, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	require.NoError(t, err)
	defer func() { _ = tLn.Close() }()

	var mu sync.Mutex
	var stopFns []func()
	addStop := func(fn func()) {
		mu.Lock()
		stopFns = append(stopFns, fn)
		mu.Unlock()
	}
	defer func() {
		mu.Lock()
		fns := stopFns
		mu.Unlock()
		for _, fn := range fns {
			fn()
		}
	}()

	// Accept QUIC peers and send Attached + optional Migrate.
	var qCount atomic.Int32
	qMigrateTarget := make(chan string, 1)
	go func() {
		for {
			qc, aErr := qLn.Accept(context.Background())
			if aErr != nil {
				return
			}
			n := qCount.Add(1)
			go func() {
				stream, sErr := qc.AcceptStream(context.Background())
				if sErr != nil {
					_ = qc.CloseWithError(1, "no stream")
					return
				}
				mc := quicmedia.NewConn(qc)
				fc := NewQUICStreamConn(qc, stream, quicmedia.NewFlowDatagramSender(qc, quicmedia.FlowEphemeral), func() error {
					mc.Stop()
					err := qc.CloseWithError(0, "done")
					mc.Wait()
					return err
				})
				sink := &tunnelTestSink{}
				mc.SetSink(sink, uint32(n))
				addStop(func() { _ = fc.Close() })

				ctx := context.Background()
				raw, rErr := fc.ReadFrame(ctx, nil)
				if rErr != nil {
					return
				}
				req, uErr := testUnmarshalRequest(raw)
				if uErr != nil || req.GetAttach() == nil {
					return
				}
				att, _ := testMarshalEvent(&testSfuEvent{Attached: &piccolopb.Attached{
					SessionId: "sess-ho", Epoch: 1, ResumeToken: []byte("res-ho"),
				}})
				_ = fc.WriteFrame(ctx, att)
				if n == 1 {
					target := <-qMigrateTarget
					mig, _ := testMarshalEvent(&testSfuEvent{Migrate: &piccolopb.Migrate{
						Url: target, ResumeToken: []byte("res-ho"), DeadlineMs: 3000,
					}})
					_ = fc.WriteFrame(ctx, mig)
				}
				for {
					if _, rErr := fc.ReadFrame(ctx, nil); rErr != nil {
						return
					}
				}
			}()
		}
	}()

	// Accept TLS/TCP peer, echo RTP, and migrate back to QUIC.
	tSink := &tunnelTestSink{}
	go func() {
		conn, aErr := tLn.Accept()
		if aErr != nil {
			return
		}
		tc := conn.(*tls.Conn)
		if hErr := tc.Handshake(); hErr != nil {
			_ = tc.Close()
			return
		}
		fc, mc := WrapMediaTunnel(context.Background(), NewTCPConn(tc))
		mc.SetSink(&mirrorTunnelSink{target: tSink, mc: mc}, 2)
		addStop(func() { _ = fc.Close() })
		ctx := context.Background()
		raw, rErr := fc.ReadFrame(ctx, nil)
		if rErr != nil {
			return
		}
		if req, uErr := testUnmarshalRequest(raw); uErr != nil || req.GetAttach() == nil {
			return
		}
		att, _ := testMarshalEvent(&testSfuEvent{Attached: &piccolopb.Attached{
			SessionId: "sess-ho", Epoch: 1, ResumeToken: []byte("res-ho-2"),
		}})
		_ = fc.WriteFrame(ctx, att)
		// Wait until RTP echoed over TCP before migrating back to QUIC.
		for {
			b, rErr := fc.ReadFrame(ctx, nil)
			if rErr != nil {
				return
			}
			req, uErr := testUnmarshalRequest(b)
			if uErr == nil && req.GetPublish() != nil {
				mig, _ := testMarshalEvent(&testSfuEvent{Migrate: &piccolopb.Migrate{
					Url: qLn.Addr().String(), ResumeToken: []byte("res-ho-2"), DeadlineMs: 3000,
				}})
				_ = fc.WriteFrame(ctx, mig)
			}
		}
	}()

	// Connector routing tLn addr -> WrapMediaTunnel(DialTCP) and qLn addr -> DialQUIC.
	qAddr := qLn.Addr().String()
	tAddr := tLn.Addr().String()
	conn := funcConnector(func(ctx context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
		if target == tAddr {
			cc, dErr := DialTCP(ctx, target, cliTLS)
			if dErr != nil {
				return nil, nil, dErr
			}
			fc, mc := WrapMediaTunnel(context.Background(), cc.ReliableConn())
			return fc, mc, nil
		}
		cc, qc, dErr := DialQUIC(ctx, target, cliTLS)
		if dErr != nil {
			return nil, nil, dErr
		}
		return cc.ReliableConn(), quicmedia.NewConn(qc), nil
	})

	cliSink := &tunnelTestSink{}
	cli := NewClient(ClientConfig{
		URL:          qAddr,
		Connector:    conn,
		Tokens:       staticToken("tok"),
		AllowMigrate: func(string) bool { return true },
	})
	cli.SetMediaSink(cliSink)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, cli.Join(ctx))
	require.Equal(t, uint32(1), cli.Generation())
	require.True(t, cli.MediaCapable())

	// Migrate QUIC (gen 1) -> TCP tunnel (gen 2).
	qMigrateTarget <- tAddr
	require.Eventually(t, func() bool {
		return cli.Generation() == 2 && cli.State() == StateAttached
	}, 3*time.Second, 10*time.Millisecond)
	require.True(t, cli.MediaCapable())
	require.Equal(t, quicmedia.MaxRTPDatagram, cli.MaxDatagramSize())

	rtp := []byte{0x80, quicmedia.DefaultPayloadType, 0x00, 0x09, 0, 0, 0, 0x50, 0xaa, 0xbb, 0xcc, 0xdd, 0x01, 0x02}
	require.True(t, cli.SendRTP(rtp))
	require.Eventually(t, func() bool {
		r, _, _ := cliSink.counts()
		return r == 1
	}, 3*time.Second, 10*time.Millisecond)

	// Trigger migrate TCP tunnel (gen 2) -> QUIC (gen 3).
	require.NoError(t, cli.Publish(ctx, nil))
	require.Eventually(t, func() bool {
		return cli.Generation() == 3 && cli.State() == StateAttached
	}, 3*time.Second, 10*time.Millisecond)
	require.True(t, cli.MediaCapable())
	require.Greater(t, cli.MaxDatagramSize(), 0)
	require.LessOrEqual(t, cli.MaxDatagramSize(), quicmedia.MaxRTPDatagram)

	require.NoError(t, cli.Leave(ctx, nil))
}

func TestMediaTunnelOverflowEvictsOnlyRTP(t *testing.T) {
	t.Run("preserves_control_frames_and_evicts_oldest_rtp", func(t *testing.T) {
		inner := newBlockingWriteReliableConn()
		fc, mc := WrapMediaTunnel(context.Background(), inner)
		defer func() { _ = fc.Close() }()

		makeRTP := func(seq byte) []byte {
			pkt := make([]byte, 12+4)
			pkt[0] = 0x80
			pkt[1] = quicmedia.DefaultPayloadType
			pkt[3] = seq
			return pkt
		}

		// Block the writer goroutine on an initial RTP write.
		require.True(t, mc.SendRTP(makeRTP(0)))
		<-inner.writeStarted

		// Queue RTCP, final Stats, and Ephemeral frames at the head, then fill
		// the rest with RTP and overflow by 20 more RTP packets.
		rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x11223344}})
		require.NoError(t, err)
		require.True(t, mc.SendRTCP(rr))
		require.NoError(t, mc.SendStats(quicmedia.StatsReport{
			Seq:    7,
			Final:  true,
			Tracks: []quicmedia.TrackRxStats{{TrackID: 1, PlayedMs: 100}},
		}))
		eph := []byte{0x03, 'e', 'p', 'h'}
		require.NoError(t, mc.SendDatagram(eph))

		const controlCount = 2
		const rtpSlots = tunnelMediaQueueCap - controlCount
		const overflow = 20
		for i := 1; i <= rtpSlots+overflow-1; i++ {
			require.True(t, mc.SendRTP(makeRTP(byte(i))))
		}

		close(inner.releaseWrite)
		require.Eventually(t, func() bool {
			inner.mu.Lock()
			defer inner.mu.Unlock()
			return len(inner.written) == 1+tunnelMediaQueueCap
		}, 2*time.Second, 10*time.Millisecond)

		inner.mu.Lock()
		defer inner.mu.Unlock()
		// Frame 0 is the blocked initial RTP(0).
		require.Equal(t, byte(quicmedia.FlowRTP), inner.written[0][0])
		require.Equal(t, byte(0), inner.written[0][4])
		// Control frames stay intact at the head in FIFO order; FlowEphemeral is shed first.
		require.Equal(t, byte(quicmedia.FlowRTCP), inner.written[1][0])
		require.Equal(t, rr, inner.written[1][1:])
		require.Equal(t, byte(quicmedia.FlowStats), inner.written[2][0])
		// FlowEphemeral was evicted first, then overflow-1 oldest RTP packets.
		for i := 0; i < rtpSlots; i++ {
			got := inner.written[1+controlCount+i]
			require.Equal(t, byte(quicmedia.FlowRTP), got[0])
			require.Equal(t, byte(overflow+i), got[4])
		}
	})

	t.Run("drops_new_rtp_when_full_of_control_frames", func(t *testing.T) {
		inner := newBlockingWriteReliableConn()
		fc, mc := WrapMediaTunnel(context.Background(), inner)
		defer func() { _ = fc.Close() }()

		blocker := make([]byte, 12+4)
		blocker[0] = 0x80
		blocker[1] = quicmedia.DefaultPayloadType
		require.True(t, mc.SendRTP(blocker))
		<-inner.writeStarted

		rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x55667788}})
		require.NoError(t, err)
		for range tunnelMediaQueueCap {
			require.True(t, mc.SendRTCP(rr))
		}
		// All 64 queued slots hold RTCP; incoming RTP must be dropped instead of evicting RTCP.
		require.False(t, mc.SendRTP(blocker))

		close(inner.releaseWrite)
		require.Eventually(t, func() bool {
			inner.mu.Lock()
			defer inner.mu.Unlock()
			return len(inner.written) == 1+tunnelMediaQueueCap
		}, 2*time.Second, 10*time.Millisecond)

		inner.mu.Lock()
		defer inner.mu.Unlock()
		for i := 1; i < len(inner.written); i++ {
			require.Equal(t, byte(quicmedia.FlowRTCP), inner.written[i][0])
			require.Equal(t, rr, inner.written[i][1:])
		}
	})

	t.Run("non_rtp_evicts_oldest_rtp_when_full", func(t *testing.T) {
		inner := newBlockingWriteReliableConn()
		fc, mc := WrapMediaTunnel(context.Background(), inner)
		defer func() { _ = fc.Close() }()

		blocker := make([]byte, quicmedia.MinRTP+4)
		blocker[0] = 0x80
		blocker[1] = quicmedia.DefaultPayloadType
		require.True(t, mc.SendRTP(blocker))
		<-inner.writeStarted

		for range tunnelMediaQueueCap {
			require.True(t, mc.SendRTP(blocker))
		}
		rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x11223344}})
		require.NoError(t, err)
		require.True(t, mc.SendRTCP(rr))
		require.False(t, mc.SendEphemeral([]byte{0x42}))

		close(inner.releaseWrite)
		require.Eventually(t, func() bool {
			inner.mu.Lock()
			defer inner.mu.Unlock()
			return len(inner.written) == 1+tunnelMediaQueueCap
		}, 2*time.Second, 10*time.Millisecond)

		inner.mu.Lock()
		defer inner.mu.Unlock()
		var rtcpN, ephN int
		for i := 1; i < len(inner.written); i++ {
			switch uint64(inner.written[i][0]) {
			case quicmedia.FlowRTCP:
				rtcpN++
			case quicmedia.FlowEphemeral:
				ephN++
			}
		}
		require.Equal(t, 1, rtcpN)
		require.Equal(t, 0, ephN)
	})
}

func TestTunnelSerializesFinalStatsBeforeCloseWhenWriterBlocked(t *testing.T) {
	inner := newBlockingWriteReliableConn()
	fc, mc := WrapMediaTunnel(context.Background(), inner)
	defer func() { _ = fc.Close() }()

	// Occupy the tunnel writer with an earlier signaling frame.
	earlyDone := make(chan error, 1)
	go func() {
		earlyDone <- fc.WriteFrame(context.Background(), []byte{FramePublish})
	}()
	<-inner.writeStarted

	// Queue QST1 FINAL while the writer is already blocked.
	require.NoError(t, mc.SendStats(quicmedia.StatsReport{Seq: 1, Final: true}))

	// Queue FrameClientClose right after; it must wait behind FINAL.
	closeFrame, err := MarshalTypedFrame(FrameClientClose, &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_LEAVE})
	require.NoError(t, err)
	closeDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		closeDone <- fc.WriteFrame(ctx, closeFrame)
	}()

	// Release the blocked writer and verify wire order: Publish, FINAL, Close.
	close(inner.releaseWrite)
	require.NoError(t, <-earlyDone)
	require.NoError(t, <-closeDone)

	inner.mu.Lock()
	defer inner.mu.Unlock()
	require.Len(t, inner.written, 3)
	require.Equal(t, byte(FramePublish), inner.written[0][0])
	require.Equal(t, byte(quicmedia.FlowStats), inner.written[1][0])
	require.NotZero(t, inner.written[1][1]&quicmedia.StatsFlagFinal)
	require.Equal(t, byte(FrameClientClose), inner.written[2][0])
}

func TestTunnelFlushFinalStatsRespectsDeadlineWhenStalled(t *testing.T) {
	inner := newBlockingWriteReliableConn()
	fc, mc := WrapMediaTunnel(context.Background(), inner)
	defer func() {
		close(inner.releaseWrite)
		_ = fc.Close()
	}()

	go func() {
		_ = fc.WriteFrame(context.Background(), []byte{FramePublish})
	}()
	<-inner.writeStarted

	require.NoError(t, mc.SendStats(quicmedia.StatsReport{Seq: 1, Final: true}))

	fl := fc.(interface{ flushFinalStats(context.Context) error })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := fl.flushFinalStats(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestTunnelRejectsEmptyFrameAndPreservesPendingFinalOrder(t *testing.T) {
	inner := newBlockingWriteReliableConn()
	fc, mc := WrapMediaTunnel(context.Background(), inner)
	tc := fc.(*tunnelConn)
	defer func() {
		close(inner.releaseWrite)
		_ = fc.Close()
	}()

	require.Error(t, fc.WriteFrame(context.Background(), nil))
	require.Error(t, fc.WriteFrame(context.Background(), []byte{}))

	// Block the writer so mediaBuf can fill with non-RTP control frames.
	go func() {
		_ = fc.WriteFrame(context.Background(), []byte{FramePublish})
	}()
	<-inner.writeStarted

	for range tunnelMediaQueueCap {
		require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowRTCP, 0x80, 0xc9}))
	}
	require.NoError(t, mc.SendStats(quicmedia.StatsReport{Seq: 10, Final: true}))
	// Non-final stats must be ignored while FINAL is pending.
	require.False(t, tc.enqueueMedia([]byte{quicmedia.FlowStats, quicmedia.StatsVersion << 4, 11}))
	// A newer FINAL replaces pendingFinal instead of entering mediaBuf ahead of it.
	require.True(t, mc.SendStats(quicmedia.StatsReport{Seq: 12, Final: true}) == nil)

	pending := tc.popPendingFlowStats()
	require.Len(t, pending, 1)
	snap, err := quicmedia.ParseStatsReport((*pending[0])[1:])
	require.NoError(t, err)
	require.True(t, snap.Final)
	require.Equal(t, uint64(12), snap.Seq)
	tc.putBuf(pending[0])
}

func TestTunnelEnqueueSheddingAndPopPriority(t *testing.T) {
	inner := newBlockingWriteReliableConn()
	fc, _ := WrapMediaTunnel(context.Background(), inner)
	tc := fc.(*tunnelConn)
	defer func() {
		close(inner.releaseWrite)
		_ = fc.Close()
	}()

	// Hold writerLoop busy so mediaBuf does not drain during assertions.
	go func() {
		_ = fc.WriteFrame(context.Background(), []byte{FramePublish})
	}()
	<-inner.writeStarted

	// Fill queue: EPHEMERAL, RTP, RTCP, STATS, then remaining RTCP.
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowEphemeral, 1}))
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowRTP, 2}))
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowRTCP, 3}))
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowStats, 4}))
	for i := 4; i < tunnelMediaQueueCap; i++ {
		require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowRTCP, 10}))
	}

	// Incoming ephemeral evicts the oldest queued ephemeral instead of dropping newer state.
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowEphemeral, 99}))

	// Incoming RTP evicts oldest ephemeral (99) first.
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowRTP, 5}))

	// Next incoming RTP evicts oldest RTP (2), keeping RTCP and STATS.
	require.True(t, tc.enqueueMedia([]byte{quicmedia.FlowRTP, 6}))

	// With no ephemeral queued, incoming ephemeral is dropped without evicting RTP/RTCP/STATS.
	require.False(t, tc.enqueueMedia([]byte{quicmedia.FlowEphemeral, 100}))

	// Pop order must be ctrl (RTCP/STATS) > RTP > EPHEMERAL.
	var popped [][]byte
	for {
		item, ok := tc.popMedia()
		if !ok {
			break
		}
		popped = append(popped, append([]byte(nil), (*item.bp)...))
		tc.putBuf(item.bp)
	}
	require.Len(t, popped, tunnelMediaQueueCap)
	// First tunnelMediaQueueCap-2 items must be ctrl (FlowRTCP or FlowStats).
	ctrlCount := tunnelMediaQueueCap - 2
	for i := 0; i < ctrlCount; i++ {
		f := popped[i][0]
		require.True(t, f == quicmedia.FlowRTCP || f == quicmedia.FlowStats, "idx %d flow %d", i, f)
	}
	require.Equal(t, []byte{quicmedia.FlowRTP, 5}, popped[ctrlCount])
	require.Equal(t, []byte{quicmedia.FlowRTP, 6}, popped[ctrlCount+1])
}
