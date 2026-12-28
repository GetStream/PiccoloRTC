package piccolo

import (
	"context"
	"testing"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

func TestLeaveFinalStatsDeepCopiesTracks(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()

	srvAccepted := make(chan *quic.Conn, 1)
	go func() {
		qc, acceptErr := qln.Accept(context.Background())
		if acceptErr == nil {
			srvAccepted <- qc
		}
	}()

	cliQC, err := quic.DialAddr(context.Background(), qln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer cliQC.CloseWithError(0, "done")
	srvQC := <-srvAccepted
	defer srvQC.CloseWithError(0, "done")

	mc := quicmedia.NewConn(cliQC)
	defer mc.Close()

	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, mc, nil
		}),
	})
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	tracks := []quicmedia.TrackRxStats{{TrackID: 1, PlayedMs: 100}}
	stats := &quicmedia.StatsReport{Seq: 1, Tracks: tracks}
	// Trigger a pre-canceled Leave so Leave returns while the SendStats goroutine may still run.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = cli.Leave(cancelCtx, stats)
	for i := range 200 {
		tracks[0].PlayedMs = uint32(i)
		tracks[0].TrackID = uint32(i + 1)
	}
}

func TestLeaveFinalStatsTooManyTracks(t *testing.T) {
	srvTLS, cliTLS := testQUICCert(t)
	qln, err := quic.ListenAddr("127.0.0.1:0", srvTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer qln.Close()

	srvAccepted := make(chan *quic.Conn, 1)
	go func() {
		qc, acceptErr := qln.Accept(context.Background())
		if acceptErr == nil {
			srvAccepted <- qc
		}
	}()

	cliQC, err := quic.DialAddr(context.Background(), qln.Addr().String(), cliTLS, &quic.Config{EnableDatagrams: true})
	require.NoError(t, err)
	defer cliQC.CloseWithError(0, "done")
	srvQC := <-srvAccepted
	defer srvQC.CloseWithError(0, "done")

	mc := quicmedia.NewConn(cliQC)
	defer mc.Close()
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, mc, nil
		}),
	})
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	err = cli.Leave(context.Background(), &quicmedia.StatsReport{
		Seq:    1,
		Tracks: make([]quicmedia.TrackRxStats, quicmedia.MaxStatsTracks+1),
	})
	require.ErrorIs(t, err, quicmedia.ErrInvalidStats)
}
