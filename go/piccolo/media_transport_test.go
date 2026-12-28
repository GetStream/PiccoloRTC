package piccolo

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

func newTestQUICPair(t *testing.T) (*quic.Conn, *quic.Conn) {
	t.Helper()
	srvTLS, cliTLS := testQUICCert(t)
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

func TestCallREDToNACKOrderingAndRemoteMuteAndGrantGate(t *testing.T) {
	srvQC, cliQC := newTestQUICPair(t)
	srvMC := quicmedia.NewConn(srvQC)
	t.Cleanup(srvMC.Close)
	cliMC := quicmedia.NewConn(cliQC)
	t.Cleanup(cliMC.Close)

	srvStreamCh := make(chan *quic.Stream, 1)
	go func() {
		st, err := srvQC.AcceptStream(context.Background())
		if err == nil {
			srvStreamCh <- st
		}
	}()
	cliStream, err := cliQC.OpenStreamSync(context.Background())
	require.NoError(t, err)
	cliFC := NewQUICStreamConn(cliQC, cliStream, cliMC.EphemeralSender(), func() error { return nil })

	var rtcpMu sync.Mutex
	var nacks []rtcp.Packet
	srvMC.SetSink(&callTestQUICSink{
		onRTCP: func(pkts []rtcp.Packet) {
			rtcpMu.Lock()
			nacks = append(nacks, pkts...)
			rtcpMu.Unlock()
		},
	}, 1)

	const remoteSSRC = uint32(0x55667788)
	call := NewCall(CallConfig{
		URL:    "wss://entry.example/signal/v2",
		Tokens: staticToken("jwt"),
		Audio: CallAudioConfig{
			Publish: true,
			SSRC:    0x11223344,
		},
		StatsInterval: -1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})
	defer func() { _ = call.Leave(context.Background()) }()

	srvFCCh := make(chan ReliableConn, 1)
	go func() {
		srvStream := <-srvStreamCh
		srvFC := NewQUICStreamConn(srvQC, srvStream, srvMC.EphemeralSender(), func() error { return nil })
		srvFCCh <- srvFC
		_ = readReq(t, srvFC)
		sendEv(t, srvFC, &testSfuEvent{
			Attached: &piccolopb.Attached{
				SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1,
				SessionUpdate: &piccolopb.SessionUpdate{
					Grants: &piccolopb.CallGrants{CanPublishAudio: true},
				},
			},
		})
		_ = readReq(t, srvFC) // Publish
		sendEv(t, srvFC, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{{
					ParticipantId: 2, UserId: "bob", SessionId: "sb",
					Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
						TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
						Encodings: []*piccolopb.Encoding{{
							Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
							PayloadType:    uint32(quicmedia.DefaultPayloadType),
							RedPayloadType: uint32(quicmedia.REDPayloadType),
						}},
						Layers: []*piccolopb.Layer{{Ssrc: remoteSSRC}},
					}}},
				}},
			},
		})
	}()
	require.NoError(t, call.Join(context.Background()))
	srvFC := <-srvFCCh
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(remoteSSRC, quicmedia.REDPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	// (a) Packet 10 lost, RED packet 11 [9, 10, 11] arrives -> zero NACKs emitted.
	var buf [quicmedia.MaxRTPDatagram]byte
	call.handleRTP(makeAudioRTP(remoteSSRC, 9, 9*960, false, []byte{0x48, 0x09, 0x01}))
	red11, ok := quicmedia.PackREDMultiIntoCap(buf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 11, 11*960, remoteSSRC, []quicmedia.REDBlock{
		{TS: 9 * 960, Payload: []byte{0x48, 0x09, 0x01}},
		{TS: 10 * 960, Payload: []byte{0x48, 0x0a, 0x01}},
	}, []byte{0x48, 0x0b, 0x01}, quicmedia.MaxRTPDatagram)
	require.True(t, ok)
	call.handleRTP(red11)
	require.Equal(t, uint64(0), call.Stats().DuplicatesDropped)

	// Lossless RED packet 12 [10, 11, 12] -> zero duplicatesDropped increment for recovered blocks.
	red12, ok := quicmedia.PackREDMultiIntoCap(buf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 12, 12*960, remoteSSRC, []quicmedia.REDBlock{
		{TS: 10 * 960, Payload: []byte{0x48, 0x0a, 0x01}},
		{TS: 11 * 960, Payload: []byte{0x48, 0x0b, 0x01}},
	}, []byte{0x48, 0x0c, 0x01}, quicmedia.MaxRTPDatagram)
	require.True(t, ok)
	call.handleRTP(red12)
	require.Equal(t, uint64(0), call.Stats().DuplicatesDropped)

	// Wait briefly to confirm no NACK was sent on RTCP.
	time.Sleep(50 * time.Millisecond)
	rtcpMu.Lock()
	require.Empty(t, nacks)
	rtcpMu.Unlock()

	// Remote mute clears RED history.
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x01, 0x02}, 960))
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x03, 0x04}, 960))
	call.mu.Lock()
	require.Equal(t, 2, call.txPrevLen)
	call.mu.Unlock()
	sendEv(t, srvFC, &testSfuEvent{
		SessionUpdate: &piccolopb.SessionUpdate{
			RemoteMutes: []*piccolopb.RemoteMute{{TrackId: call.audio.TrackID}},
		},
	})
	require.Eventually(t, func() bool { return call.Audio.Muted() }, 2*time.Second, 5*time.Millisecond)
	call.mu.Lock()
	require.Equal(t, 0, call.txPrevLen)
	call.mu.Unlock()

	// Unmute then revoke CanPublishAudio grant -> WriteOpus stops uplink immediately.
	require.NoError(t, call.Audio.SetMuted(context.Background(), false))
	require.True(t, call.Audio.WriteOpus([]byte{0x05}, 960))
	sendEv(t, srvFC, &testSfuEvent{
		SessionUpdate: &piccolopb.SessionUpdate{
			Grants: &piccolopb.CallGrants{CanPublishAudio: false},
		},
	})
	require.Eventually(t, func() bool { return !call.Audio.CanPublish() }, 2*time.Second, 5*time.Millisecond)
	require.False(t, call.Audio.WriteOpus([]byte{0x06}, 960))
	call.mu.Lock()
	require.Equal(t, 0, call.txPrevLen)
	call.mu.Unlock()
}

type callTestQUICSink struct {
	onRTP  func([]byte)
	onRTCP func([]rtcp.Packet)
}

func (s *callTestQUICSink) OnRTP(pkt []byte) {
	if s.onRTP != nil {
		s.onRTP(pkt)
	}
}

func (s *callTestQUICSink) OnRTCP(pkts []rtcp.Packet) {
	if s.onRTCP != nil {
		s.onRTCP(pkts)
	}
}
func (s *callTestQUICSink) OnStats(quicmedia.StatsSnapshot) {}
