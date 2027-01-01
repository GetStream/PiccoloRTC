package quicmedia

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

type recordingSink struct {
	mu         sync.Mutex
	rtps       [][]byte
	rtcps      [][]rtcp.Packet
	stats      []StatsSnapshot
	activities [][]byte
}

func (s *recordingSink) OnRTP(pkt []byte) {
	cp := append([]byte(nil), pkt...)
	s.mu.Lock()
	s.rtps = append(s.rtps, cp)
	s.mu.Unlock()
}

func (s *recordingSink) OnRTCP(pkts []rtcp.Packet) {
	s.mu.Lock()
	s.rtcps = append(s.rtcps, pkts)
	s.mu.Unlock()
}

func (s *recordingSink) OnStats(snap StatsSnapshot) {
	s.mu.Lock()
	s.stats = append(s.stats, snap)
	s.mu.Unlock()
}

func (s *recordingSink) OnEphemeral(frame []byte) {
	cp := append([]byte(nil), frame...)
	s.mu.Lock()
	s.activities = append(s.activities, cp)
	s.mu.Unlock()
}

func testQUICPair(t testing.TB) (*quic.Conn, *quic.Conn) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	require.NoError(t, err)
	srvTLS := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		NextProtos:   []string{"qcs1"},
		MinVersion:   tls.VersionTLS13,
	}
	cliTLS := &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"qcs1"},
		MinVersion:         tls.VersionTLS13,
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	srvCh := make(chan *quic.Conn, 1)
	go func() {
		c, aErr := ln.Accept(context.Background())
		if aErr == nil {
			srvCh <- c
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cli, err := quic.DialAddr(ctx, ln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	srv := <-srvCh
	t.Cleanup(func() {
		_ = cli.CloseWithError(0, "done")
		_ = srv.CloseWithError(0, "done")
	})
	return srv, cli
}

func TestConnKeepsDatagramsSentBeforeSink(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	const early = 10
	for i := range early {
		require.True(t, cliConn.SendRTP([]byte{0x80, DefaultPayloadType, 0, byte(i), 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}))
	}
	// The stream round trip proves the server has received the datagrams sent before it.
	st, err := cliQC.OpenStream()
	require.NoError(t, err)
	_, err = st.Write([]byte{1})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	srvSt, err := srvQC.AcceptStream(ctx)
	require.NoError(t, err)
	_, err = srvSt.Read(make([]byte, 1))
	require.NoError(t, err)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 1)
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == early
	}, 2*time.Second, time.Millisecond)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	for i, pkt := range sink.rtps {
		require.Equal(t, byte(i), pkt[3])
	}
}

func TestConnMultiplexesAllFlowsAndRateLimitsStats(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 7)
	cliSink := &recordingSink{}
	cliConn.SetSink(cliSink, 1)

	// Flow 0: valid RTP arrives; invalid dropped.
	rtp := []byte{0x80, DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.True(t, cliConn.SendRTP(rtp))
	require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowRTP, []byte{0x00, 0x01})))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 1
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, rtp, sink.rtps[0])
	sink.mu.Unlock()

	// Flow 1: compound RTCP arrives.
	rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x99}})
	require.NoError(t, err)
	require.True(t, cliConn.SendRTCP(rr))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtcps) == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Flow 2: QST1 burst allows 4, drops 5th within 1s, ignores stale seq,
	// allows Final to bypass the empty bucket at most once per connection.
	// QUIC datagrams may reorder on loopback, so wait for the burst of 4
	// before sending Final reports to prevent Final from advancing lastSeq ahead
	// of an in-flight non-final report.
	for seq := uint64(1); seq <= 5; seq++ {
		require.NoError(t, cliConn.SendStats(StatsReport{Seq: seq}))
	}
	stale, err := AppendStatsReport(nil, StatsReport{Seq: 1})
	require.NoError(t, err)
	require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowStats, stale)))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.stats) == 4
	}, 2*time.Second, 10*time.Millisecond)
	require.NoError(t, cliConn.SendStats(StatsReport{Seq: 6, Final: true}))
	require.NoError(t, cliConn.SendStats(StatsReport{Seq: 7, Final: true}))

	// Sentinel RTP datagram sent directly after seq 7 ensures seq 7 has been processed before checking stats.
	require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowRTP, rtp)))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 2
	}, 2*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.stats) == 5
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	seen := make(map[uint64]bool, 4)
	for i := 0; i < 4; i++ {
		seq := sink.stats[i].Report.Seq
		require.GreaterOrEqual(t, seq, uint64(1))
		require.LessOrEqual(t, seq, uint64(5))
		require.False(t, seen[seq], "duplicate stats seq %d", seq)
		seen[seq] = true
		require.False(t, sink.stats[i].Report.Final)
	}
	require.Equal(t, uint64(6), sink.stats[4].Report.Seq)
	require.True(t, sink.stats[4].Report.Final)
	require.Equal(t, uint32(7), sink.stats[4].AttachmentGen)
	sink.mu.Unlock()

	// Flow 3: EphemeralSender dispatches to client EphemeralSink.
	require.NoError(t, srvConn.EphemeralSender().SendDatagram([]byte("act")))
	require.Eventually(t, func() bool {
		cliSink.mu.Lock()
		defer cliSink.mu.Unlock()
		return len(cliSink.activities) == 1
	}, 2*time.Second, 10*time.Millisecond)
	cliSink.mu.Lock()
	require.Equal(t, []byte("act"), cliSink.activities[0])
	cliSink.mu.Unlock()

	// Closing quicmedia.Conn leaves underlying QUIC connection alive.
	srvConn.Close()
	require.NoError(t, srvQC.Context().Err())

	// SendRTP/SendRTCP/SendStats never panic after Close and return false/error.
	require.False(t, srvConn.SendRTP(rtp))
	require.False(t, srvConn.SendRTCP(rr))
	require.Error(t, srvConn.SendStats(StatsReport{Seq: 100}))
}

func TestConnStatsSnapshotNoAliasing(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 1)

	require.NoError(t, cliConn.SendStats(StatsReport{
		Seq:    1,
		Tracks: []TrackRxStats{{TrackID: 11, PlayedMs: 1000}},
	}))
	require.NoError(t, cliConn.SendStats(StatsReport{
		Seq:    2,
		Tracks: []TrackRxStats{{TrackID: 22, PlayedMs: 2000}},
	}))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.stats) == 2
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, uint32(11), sink.stats[0].Report.Tracks[0].TrackID)
	require.Equal(t, uint32(22), sink.stats[1].Report.Tracks[0].TrackID)
	sink.mu.Unlock()
}

func TestFlowRTPAcceptsMarkerSetPT64To95(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &recordingSink{}
	srvConn.SetSink(sink, 1)

	// PT 72 with marker bit set produces byte[1] == 200 (would match RTCP SR under RFC 5761).
	pkt := []byte{0x80, 0x80 | 72, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xab}
	require.True(t, IsRTCP(pkt))
	require.True(t, cliConn.SendRTP(pkt))
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) == 1
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, pkt, sink.rtps[0])
	sink.mu.Unlock()
}

type blockingEphemeralSink struct {
	entered chan struct{}
	release chan struct{}
	mu      sync.Mutex
	frames  [][]byte
	rtps    int
}

func (s *blockingEphemeralSink) OnRTP([]byte) {
	s.mu.Lock()
	s.rtps++
	s.mu.Unlock()
}
func (s *blockingEphemeralSink) OnRTCP([]rtcp.Packet)  {}
func (s *blockingEphemeralSink) OnStats(StatsSnapshot) {}
func (s *blockingEphemeralSink) OnEphemeral(f []byte) {
	select {
	case <-s.entered:
	default:
		close(s.entered)
	}
	<-s.release
	s.mu.Lock()
	s.frames = append(s.frames, append([]byte(nil), f...))
	s.mu.Unlock()
}

func TestEphemeralMailboxDoesNotBlockRTPAndDropsOldest(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	sink := &blockingEphemeralSink{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	srvConn.SetSink(sink, 1)

	require.NoError(t, cliConn.EphemeralSender().SendDatagram([]byte("first")))
	<-sink.entered

	// Overflow the bounded ephemeral ring while OnEphemeral is blocked, and send an RTP packet.
	total := ephemQueueCap + 2
	for i := range total {
		payload := []byte(fmt.Sprintf("ev-%02d", i))
		if i == total-1 {
			payload = []byte("latest")
		}
		require.NoError(t, cliQC.SendDatagram(AppendFlowDatagram(nil, FlowEphemeral, payload)))
	}
	rtp := []byte{0x80, DefaultPayloadType, 0x00, 0x01, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.True(t, cliConn.SendRTP(rtp))

	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return sink.rtps == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Wait briefly for the reader loop to enqueue the burst into the ring before unblocking.
	require.Eventually(t, func() bool {
		srvConn.mu.Lock()
		defer srvConn.mu.Unlock()
		return srvConn.ephemQueue.count == ephemQueueCap
	}, 2*time.Second, 5*time.Millisecond)

	close(sink.release)
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.frames) >= 2 && string(sink.frames[len(sink.frames)-1]) == "latest"
	}, 2*time.Second, 10*time.Millisecond)
	sink.mu.Lock()
	require.Equal(t, []byte("first"), sink.frames[0])
	require.Equal(t, []byte("latest"), sink.frames[len(sink.frames)-1])
	require.Equal(t, 1+ephemQueueCap, len(sink.frames))
	// Oldest two frames (ev-00, ev-01) must have been evicted.
	for _, f := range sink.frames[1:] {
		require.NotEqual(t, []byte("ev-00"), f)
		require.NotEqual(t, []byte("ev-01"), f)
	}
	sink.mu.Unlock()

	// Verify a small burst of 4 distinct frames is preserved in FIFO order without clobbering.
	burstSink := &recordingSink{}
	srvConn.SetSink(burstSink, 2)
	for _, name := range []string{"b0", "b1", "b2", "b3"} {
		require.NoError(t, cliConn.EphemeralSender().SendDatagram([]byte(name)))
	}
	require.Eventually(t, func() bool {
		burstSink.mu.Lock()
		defer burstSink.mu.Unlock()
		return len(burstSink.activities) == 4
	}, 2*time.Second, 10*time.Millisecond)
	burstSink.mu.Lock()
	require.Equal(t, [][]byte{[]byte("b0"), []byte("b1"), []byte("b2"), []byte("b3")}, burstSink.activities)
	burstSink.mu.Unlock()
}

type nopSink struct{}

func (nopSink) OnRTP([]byte)          {}
func (nopSink) OnRTCP([]rtcp.Packet)  {}
func (nopSink) OnStats(StatsSnapshot) {}

func BenchmarkSendRTP(b *testing.B) {
	srvQC, cliQC := testQUICPair(b)
	srvConn := NewConn(srvQC)
	defer srvConn.Close()
	cliConn := NewConn(cliQC)
	defer cliConn.Close()
	srvConn.SetSink(nopSink{}, 1)

	pkt := make([]byte, 12+160)
	pkt[0] = 0x80
	pkt[1] = DefaultPayloadType
	b.ReportAllocs()
	for b.Loop() {
		cliConn.SendRTP(pkt)
	}
}

func BenchmarkDispatchRTP(b *testing.B) {
	c := &Conn{doneCh: make(chan struct{}), sink: nopSink{}}
	pkt := make([]byte, 12+160)
	pkt[0] = 0x80
	pkt[1] = DefaultPayloadType
	b.ReportAllocs()
	for b.Loop() {
		c.handleRTP(pkt)
	}
}

func TestInvalidFlowAndEnqueueAfterRemoteClose(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	// Flow > maxFlowID (including unregistered flow 4 and varint max) must be rejected.
	const badFlow = ^uint64(0)
	dst := []byte{0xaa}
	require.Equal(t, dst, AppendFlowDatagram(dst, badFlow, []byte{0x01}))
	require.Equal(t, dst, AppendFlowDatagram(dst, FlowEphemeral+1, []byte{0x01}))
	badSender := NewFlowDatagramSender(cliQC, badFlow)
	require.ErrorIs(t, badSender.SendDatagram([]byte{0x01}), ErrInvalidFlow)
	unregSender := NewFlowDatagramSender(cliQC, FlowEphemeral+1)
	require.ErrorIs(t, unregSender.SendDatagram([]byte{0x01}), ErrInvalidFlow)
	_, _, err := ParseFlowDatagram([]byte{0x40, 0x00, 0x01})
	require.ErrorIs(t, err, ErrInvalidFlow)
	_, _, err = ParseFlowDatagram([]byte{0x04, 0x01})
	require.ErrorIs(t, err, ErrInvalidFlow)
	_, _, err = ParseFlowDatagram([]byte{0x00})
	require.ErrorIs(t, err, ErrTruncated)

	// Empty and oversize frames are rejected before they can pin ring-slot capacity.
	require.ErrorIs(t, cliConn.EphemeralSender().SendDatagram(nil), ErrTruncated)
	require.ErrorIs(t, cliConn.EphemeralSender().SendDatagram(make([]byte, MaxRTPDatagram+1)), ErrTooLong)

	// After remote QUIC close, SendRTP must return false instead of stranding packets.
	_ = srvQC.CloseWithError(0, "remote closed")
	require.Eventually(t, func() bool {
		return cliQC.Context().Err() != nil
	}, 2*time.Second, 5*time.Millisecond)
	pkt := make([]byte, 12+16)
	pkt[0] = 0x80
	pkt[1] = DefaultPayloadType
	require.False(t, cliConn.SendRTP(pkt))
}

func TestZeroTrackStatsDoesNotExposeScratchSlice(t *testing.T) {
	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	got := make(chan StatsSnapshot, 2)
	srvConn.SetSink(statsChanSink{ch: got}, 1)

	require.NoError(t, cliConn.SendStats(StatsReport{Seq: 1}))
	var first StatsSnapshot
	select {
	case first = <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first zero-track stats report")
	}
	require.Nil(t, first.Report.Tracks)
	require.Equal(t, 0, cap(first.Report.Tracks))

	// Appending to the retained snapshot slice must not race with subsequent reports.
	first.Report.Tracks = append(first.Report.Tracks, TrackRxStats{TrackID: 77, PlayedMs: 999})
	require.NoError(t, cliConn.SendStats(StatsReport{
		Seq:    2,
		Tracks: []TrackRxStats{{TrackID: 42, PlayedMs: 123}},
	}))
	select {
	case second := <-got:
		require.Len(t, second.Report.Tracks, 1)
		require.Equal(t, uint32(42), second.Report.Tracks[0].TrackID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second stats report")
	}
	require.Equal(t, uint32(77), first.Report.Tracks[0].TrackID)
}

type statsChanSink struct{ ch chan StatsSnapshot }

func (s statsChanSink) OnRTP([]byte)               {}
func (s statsChanSink) OnRTCP([]rtcp.Packet)       {}
func (s statsChanSink) OnStats(snap StatsSnapshot) { s.ch <- snap }

func TestMaxDatagramSize(t *testing.T) {
	var nilConn *Conn
	require.Equal(t, 0, nilConn.MaxDatagramSize())
	require.Equal(t, 0, (&Conn{}).MaxDatagramSize())

	srvQC, cliQC := testQUICPair(t)
	srvConn := NewConn(srvQC)
	t.Cleanup(srvConn.Close)
	cliConn := NewConn(cliQC)
	t.Cleanup(cliConn.Close)

	require.Greater(t, cliConn.MaxDatagramSize(), 0)
	require.LessOrEqual(t, cliConn.MaxDatagramSize(), MaxRTPDatagram)
	cliConn.recordDatagramErr(&quic.DatagramTooLargeError{MaxDatagramPayloadSize: 1024})
	require.Equal(t, 1024, cliConn.MaxDatagramSize())
	require.Equal(t, 1023, cliConn.MaxRTPSize())

	// SendRTP rejects packets exceeding MaxRTPSize() synchronously and accepts exact fit.
	tooBig := make([]byte, 1024)
	tooBig[0] = 0x80
	tooBig[1] = DefaultPayloadType
	require.False(t, cliConn.SendRTP(tooBig))

	exact := make([]byte, 1023)
	exact[0] = 0x80
	exact[1] = DefaultPayloadType
	require.True(t, cliConn.SendRTP(exact))

	// SendEphemeral and SendDatagram enforce MaxRTPSize() (MaxDatagramSize()-1 for the 1-byte flow prefix).
	require.False(t, cliConn.SendEphemeral(make([]byte, 1024)))
	require.True(t, cliConn.SendEphemeral(make([]byte, 1023)))
	require.ErrorIs(t, cliConn.SendDatagram(make([]byte, 1024)), ErrTooLong)
	require.NoError(t, cliConn.SendDatagram(make([]byte, 1023)))

	// Tunnel mode keeps full MaxRTPDatagram.
	tc := NewTunnelConn(context.Background(), func([]byte) bool { return true })
	t.Cleanup(tc.Close)
	require.Equal(t, MaxRTPDatagram, tc.MaxRTPSize())
	maxPkt := make([]byte, MaxRTPDatagram)
	maxPkt[0] = 0x80
	maxPkt[1] = DefaultPayloadType
	require.True(t, tc.SendRTP(maxPkt))
	require.True(t, tc.SendEphemeral(make([]byte, MaxRTPDatagram)))
	require.False(t, tc.SendEphemeral(make([]byte, MaxRTPDatagram+1)))
	require.NoError(t, tc.SendDatagram(make([]byte, MaxRTPDatagram)))
	require.ErrorIs(t, tc.SendDatagram(make([]byte, MaxRTPDatagram+1)), ErrTooLong)
}

func TestConnRejectsOversizedRTCPAndRateLimits(t *testing.T) {
	c := NewTunnelConn(context.Background(), func([]byte) bool { return true })
	t.Cleanup(c.Close)

	sink := &recordingSink{}
	c.SetSink(sink, 1)

	rr, err := rtcp.Marshal([]rtcp.Packet{&rtcp.ReceiverReport{SSRC: 0x42}})
	require.NoError(t, err)

	// Oversized RTCP (> MaxRTPDatagram) must be rejected before parsing/delivery.
	oversized := make([]byte, MaxRTPDatagram+1)
	copy(oversized, rr)
	c.HandleDatagram(AppendFlowDatagram(nil, FlowRTCP, oversized))
	sink.mu.Lock()
	require.Empty(t, sink.rtcps)
	sink.mu.Unlock()

	// Per-connection RTCP token bucket allows at most rtcpBurst (100) back-to-back.
	for range rtcpBurst + 20 {
		c.HandleDatagram(AppendFlowDatagram(nil, FlowRTCP, rr))
	}
	sink.mu.Lock()
	require.Len(t, sink.rtcps, rtcpBurst)
	sink.mu.Unlock()

	// Nil sink drops RTCP before parsing/rate-limiting without panic.
	cNil := NewTunnelConn(context.Background(), func([]byte) bool { return true })
	t.Cleanup(cNil.Close)
	cNil.HandleDatagram(AppendFlowDatagram(nil, FlowRTCP, rr))
}

func TestConnNonRTPEvictsOldestRTPWhenFull(t *testing.T) {
	c := &Conn{
		ctx:       context.Background(),
		doneCh:    make(chan struct{}),
		outNotify: make(chan struct{}, 1),
		qc:        nil,
	}
	// Bypass nil qc check using a dummy non-nil pointer? Use a real struct? Better: test via enqueue locked state.
	c.outCount = outQueueCap
	for i := range outQueueCap {
		c.flows[i] = FlowRTP
		c.lens[i] = 4
		copy(c.slots[i][:4], []byte{FlowRTP, byte(i), 0, 0})
	}
	// Non-RTP frame should evict oldest RTP (seq 0) instead of failing.
	c.outMu.Lock()
	victim := -1
	for off := 0; off < c.outCount; off++ {
		pos := (c.outHead + off) % outQueueCap
		if c.flows[pos] == FlowRTP {
			victim = pos
			break
		}
	}
	c.outMu.Unlock()
	require.Equal(t, 0, victim)

	// Verify real enqueue path on a loopback QUIC conn without draining writeLoop.
	_, cliQC := testQUICPair(t)
	cc := &Conn{
		ctx:       context.Background(),
		doneCh:    make(chan struct{}),
		outNotify: make(chan struct{}, 1),
		qc:        quicDatagramConn{cliQC},
	}
	rtpPkt := make([]byte, MinRTP)
	for range outQueueCap {
		require.True(t, cc.enqueue(FlowRTP, rtpPkt))
	}
	// Queue is full of RTP; RTCP, stats, and ephemeral must all succeed by evicting oldest RTP.
	require.True(t, cc.enqueue(FlowRTCP, []byte{0x80, 0xc9, 0x00, 0x01}))
	require.True(t, cc.enqueue(FlowStats, []byte{0x01}))
	require.True(t, cc.enqueue(FlowEphemeral, []byte{0x02}))

	cc.outMu.Lock()
	defer cc.outMu.Unlock()
	var rtsp, rtcpN, statsN, ephN int
	for off := 0; off < cc.outCount; off++ {
		switch cc.flows[(cc.outHead+off)%outQueueCap] {
		case FlowRTP:
			rtsp++
		case FlowRTCP:
			rtcpN++
		case FlowStats:
			statsN++
		case FlowEphemeral:
			ephN++
		}
	}
	require.Equal(t, outQueueCap-3, rtsp)
	require.Equal(t, 1, rtcpN)
	require.Equal(t, 1, statsN)
	require.Equal(t, 1, ephN)
}

func TestHandleEphemeralRejectsOversizedFrames(t *testing.T) {
	sink := &recordingSink{}
	cc := &Conn{
		ctx:    context.Background(),
		doneCh: make(chan struct{}),
		sink:   sink,
	}
	cc.handleEphemeral(nil)
	cc.handleEphemeral(make([]byte, MaxRTPDatagram+1))
	sink.mu.Lock()
	defer sink.mu.Unlock()
	require.Empty(t, sink.activities)
}

func TestNackTrackerTracksFull63SlotWindow(t *testing.T) {
	var nt NackTracker
	now := time.Now()
	nt.Record(1)
	// Skip 64 packets (seqs 2..65) and receive seq 66.
	nt.Record(66)
	var out [DefaultNackMaxPerBurst]uint16
	got := nt.CollectInto(out[:0], now)
	require.NotEmpty(t, got)
	require.Equal(t, uint16(3), got[0], "oldest NACKable seq at age 63 must remain tracked while age 64 is skipped")
}

type retainingEphemSink struct {
	mu     sync.Mutex
	frames [][]byte
	onMsg  func([]byte)
}

func (s *retainingEphemSink) OnRTP([]byte)         {}
func (s *retainingEphemSink) OnRTCP([]rtcp.Packet) {}
func (s *retainingEphemSink) OnStats(StatsSnapshot) {
}

func (s *retainingEphemSink) OnEphemeral(frame []byte) {
	s.mu.Lock()
	s.frames = append(s.frames, frame)
	fn := s.onMsg
	s.mu.Unlock()
	if fn != nil {
		fn(frame)
	}
}

func TestEphemLoopTransfersOwnedBuffers(t *testing.T) {
	var sink retainingEphemSink
	ctx, cancel := context.WithCancel(context.Background())
	cc := &Conn{
		ctx:         ctx,
		cancel:      cancel,
		doneCh:      make(chan struct{}),
		ephemNotify: make(chan struct{}, 1),
		sink:        &sink,
	}
	cc.wg.Add(1)
	go cc.ephemLoop()
	cc.handleEphemeral([]byte{42})
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.frames) == 1
	}, 2*time.Second, 5*time.Millisecond)
	cc.handleEphemeral([]byte{99})
	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.frames) == 2
	}, 2*time.Second, 5*time.Millisecond)
	cc.Close()
	sink.mu.Lock()
	defer sink.mu.Unlock()
	require.Equal(t, [][]byte{{42}, {99}}, sink.frames)
}

func TestCloseFromEphemCallbackDoesNotDeadlock(t *testing.T) {
	closed := make(chan struct{})
	cc := &Conn{
		ctx:         context.Background(),
		doneCh:      make(chan struct{}),
		ephemNotify: make(chan struct{}, 1),
	}
	cc.ctx, cc.cancel = context.WithCancel(context.Background())
	cc.sink = &retainingEphemSink{
		onMsg: func([]byte) {
			cc.Close()
			close(closed)
		},
	}
	cc.wg.Add(1)
	go cc.ephemLoop()
	cc.handleEphemeral([]byte{1})
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close() deadlocked when called from ephemLoop callback")
	}
	cc.Wait()
}

func TestPackREDMultiIntoCapRejectsZeroAndNonDecreasingOffsets(t *testing.T) {
	var dst [MaxRTPDatagram]byte
	// prevTS == ts must be rejected.
	_, ok := PackREDMultiIntoCap(dst[:0], REDPayloadType, DefaultPayloadType, false, 1, 9600, 1, []REDBlock{{TS: 9600, Payload: []byte{1, 2}}}, []byte{3, 4}, MaxRTPDatagram)
	require.False(t, ok)
	// Non-decreasing offset keeps only the valid trailing suffix.
	pkt, ok := PackREDMultiIntoCap(dst[:0], REDPayloadType, DefaultPayloadType, false, 2, 9600, 1, []REDBlock{
		{TS: 7680, Payload: []byte{1}},
		{TS: 8640, Payload: []byte{2}},
		{TS: 8000, Payload: []byte{3}},
	}, []byte{4}, MaxRTPDatagram)
	require.True(t, ok)
	blocks := SplitREDInto(nil, nil, pkt, DefaultPayloadType)
	require.Len(t, blocks, 2)
}

func TestSendRTCPAndFlowSenderRejectOversizedQUIC(t *testing.T) {
	_, cliQC := testQUICPair(t)
	mc := NewConn(cliQC)
	defer mc.Close()
	oversized := make([]byte, mc.MaxRTPSize()+1)
	require.False(t, mc.SendRTCP(oversized))
	require.ErrorIs(t, mc.EphemeralSender().SendDatagram(oversized), ErrTooLong)
}

func TestSendStatsNilQUICReturnsCanceledBeforeQueueError(t *testing.T) {
	cc := &Conn{
		ctx:    context.Background(),
		doneCh: make(chan struct{}),
	}
	err := cc.SendStats(StatsReport{Seq: 1, Final: false})
	require.ErrorIs(t, err, context.Canceled)
}

func TestConnPreSinkHoldExpiresAndDiscardsStaleDatagrams(t *testing.T) {
	prev := preSinkHold
	preSinkHold = 40 * time.Millisecond
	t.Cleanup(func() { preSinkHold = prev })

	srvQC, cliQC := testQUICPair(t)
	srv := NewConn(srvQC)
	t.Cleanup(func() {
		srv.Close()
		srv.Wait()
	})
	cli := NewConn(cliQC)
	t.Cleanup(func() {
		cli.Close()
		cli.Wait()
	})

	stale := []byte{0x80, DefaultPayloadType, 0, 1, 0, 0, 0, 0x20, 0, 0, 0, 0x99, 0xfe}
	require.True(t, cli.SendRTP(stale))

	// Wait past preSinkHold so readLoop drains and discards the stale datagram before SetSink.
	time.Sleep(120 * time.Millisecond)

	sink := &recordingSink{}
	srv.SetSink(sink, 1)

	fresh := []byte{0x80, DefaultPayloadType, 0, 2, 0, 0, 0, 0x40, 0, 0, 0, 0x99, 0xfe}
	require.True(t, cli.SendRTP(fresh))

	require.Eventually(t, func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return len(sink.rtps) >= 1
	}, 2*time.Second, 5*time.Millisecond)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	require.Len(t, sink.rtps, 1)
	require.Equal(t, byte(2), sink.rtps[0][3], "stale pre-SetSink datagram should have been discarded after preSinkHold")
}
