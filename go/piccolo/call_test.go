package piccolo

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/pion/rtcp"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

type callTestServer struct {
	fc     ReliableConn
	mc     *quicmedia.Conn
	frames chan []byte
	done   chan struct{}

	mu         sync.Mutex
	rtps       [][]byte
	rtcps      [][]rtcp.Packet
	stats      []quicmedia.StatsReport
	ephemerals [][]byte
}

func newCallTestServer(t *testing.T) (ReliableConn, *quicmedia.Conn, *callTestServer) {
	t.Helper()
	cRaw, sRaw := newPipePair()
	cliFC, cliMC := WrapMediaTunnel(context.Background(), cRaw)
	srvFC, srvMC := WrapMediaTunnel(context.Background(), sRaw)
	srv := &callTestServer{
		fc:     srvFC,
		mc:     srvMC,
		frames: make(chan []byte, 32),
		done:   make(chan struct{}),
	}
	srvMC.SetSink(callTestServerSink{srv: srv}, 1)
	go func() {
		defer close(srv.done)
		defer close(srv.frames)
		for {
			b, err := srvFC.ReadFrame(context.Background(), nil)
			if err != nil {
				return
			}
			cp := append([]byte(nil), b...)
			select {
			case srv.frames <- cp:
			default:
			}
		}
	}()
	t.Cleanup(func() {
		cliMC.Stop()
		srvMC.Stop()
		_ = cliFC.Close()
		_ = srvFC.Close()
		<-srv.done
	})
	return cliFC, cliMC, srv
}

type callTestServerSink struct {
	srv *callTestServer
}

func (s callTestServerSink) OnRTP(pkt []byte) {
	cp := append([]byte(nil), pkt...)
	s.srv.mu.Lock()
	s.srv.rtps = append(s.srv.rtps, cp)
	s.srv.mu.Unlock()
}

func (s callTestServerSink) OnRTCP(pkts []rtcp.Packet) {
	cp := append([]rtcp.Packet(nil), pkts...)
	s.srv.mu.Lock()
	s.srv.rtcps = append(s.srv.rtcps, cp)
	s.srv.mu.Unlock()
}

func (s callTestServerSink) OnStats(snap quicmedia.StatsSnapshot) {
	s.srv.mu.Lock()
	s.srv.stats = append(s.srv.stats, snap.Report)
	s.srv.mu.Unlock()
}

func (s callTestServerSink) OnEphemeral(frame []byte) {
	cp := append([]byte(nil), frame...)
	s.srv.mu.Lock()
	s.srv.ephemerals = append(s.srv.ephemerals, cp)
	s.srv.mu.Unlock()
}

func (s *callTestServer) nextReq(t *testing.T) *testSfuRequest {
	t.Helper()
	select {
	case b, ok := <-s.frames:
		require.True(t, ok, "server frame channel closed")
		req, err := testUnmarshalRequest(b)
		require.NoError(t, err)
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client request")
		return nil
	}
}

func (s *callTestServer) acceptJoin(t *testing.T, epoch uint32, grants *piccolopb.CallGrants, inbound ...*piccolopb.InboundTrack) *piccolopb.Attach {
	t.Helper()
	att := s.nextReq(t).GetAttach()
	require.NotNil(t, att)
	var it *piccolopb.InboundTracks
	if len(inbound) > 0 {
		it = &piccolopb.InboundTracks{IsSnapshot: true, Tracks: inbound}
	}
	sendEv(t, s.fc, &testSfuEvent{Attached: &piccolopb.Attached{
		SessionId:         "self-sess",
		ResumeToken:       []byte("res-1"),
		SelfParticipantId: 1,
		Epoch:             epoch,
		SessionUpdate: &piccolopb.SessionUpdate{
			Grants:        grants,
			InboundTracks: it,
		},
	}})
	return att
}

func makeAudioRTP(ssrc uint32, seq uint16, ts uint32, marker bool, body []byte) []byte {
	p := make([]byte, 12+len(body))
	p[0] = 0x80
	pt := byte(quicmedia.DefaultPayloadType)
	if marker {
		pt |= 0x80
	}
	p[1] = pt
	binary.BigEndian.PutUint16(p[2:4], seq)
	binary.BigEndian.PutUint32(p[4:8], ts)
	binary.BigEndian.PutUint32(p[8:12], ssrc)
	copy(p[12:], body)
	return p
}

func TestCallJoinPublishWriteOpusAndMute(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-1",
		Tokens:        staticToken("tok-1"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	var stateMu sync.Mutex
	var states []CallState
	unsubState := call.OnState(func(st CallState) {
		stateMu.Lock()
		states = append(states, st)
		stateMu.Unlock()
	})
	defer unsubState()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.Equal(t, StateIdle, call.Connection())
	require.False(t, call.Audio.WriteOpus([]byte{0xaa, 0xbb}, 0))

	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()

	att := srv.acceptJoin(t, 10, &piccolopb.CallGrants{CanPublishAudio: true, CanPublishVideo: false})
	require.Equal(t, []piccolopb.CodecId{piccolopb.CodecId_CODEC_ID_OPUS}, att.Codecs)

	require.Len(t, att.GetActiveTracks().GetTracks(), 1)
	tr := att.GetActiveTracks().GetTracks()[0]
	require.Equal(t, uint32(1), tr.TrackId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_AUDIO, tr.TrackType)
	require.False(t, tr.Muted)
	require.Len(t, tr.Encodings, 1)
	require.Equal(t, piccolopb.CodecId_CODEC_ID_OPUS, tr.Encodings[0].Codec)
	require.Equal(t, uint32(quicmedia.DefaultPayloadType), tr.Encodings[0].PayloadType)
	require.Equal(t, uint32(48000), tr.Encodings[0].ClockRate)
	require.Equal(t, uint32(1), tr.Encodings[0].Channels)
	require.True(t, tr.Encodings[0].Dtx)
	require.Len(t, tr.Layers, 1)
	ssrc := tr.Layers[0].Ssrc
	require.NotZero(t, ssrc)

	require.NoError(t, <-joinErr)
	require.Equal(t, StateAttached, call.Connection())

	snap := call.State()
	require.Equal(t, StateAttached, snap.Connection)
	require.Equal(t, "self-sess", snap.SessionID)
	require.Equal(t, uint32(1), snap.SelfParticipantID)
	require.Equal(t, uint32(1), snap.Generation)
	require.NotNil(t, snap.Grants)
	require.True(t, snap.Grants.CanPublishAudio)
	require.False(t, snap.Grants.CanPublishVideo)
	require.True(t, snap.Audio.CanPublish)
	require.True(t, snap.Audio.Published)
	require.False(t, snap.Audio.Muted)
	require.True(t, call.Audio.CanPublish())

	seq, ts := call.rtpSeq, call.rtpTS
	// Two Opus packets: default 960 sample increment and explicit 480.
	require.True(t, call.Audio.WriteOpus([]byte{0x01, 0x02, 0x03}, 0))
	require.True(t, call.Audio.WriteOpus([]byte{0x04, 0x05}, 480))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 2
	}, 2*time.Second, 5*time.Millisecond)

	srv.mu.Lock()
	p0, p1 := srv.rtps[0], srv.rtps[1]
	srv.mu.Unlock()
	require.Equal(t, seq, binary.BigEndian.Uint16(p0[2:4]))
	require.Equal(t, ts, binary.BigEndian.Uint32(p0[4:8]))
	require.Equal(t, ssrc, binary.BigEndian.Uint32(p0[8:12]))
	require.Equal(t, []byte{0x01, 0x02, 0x03}, p0[12:])
	require.Equal(t, seq+1, binary.BigEndian.Uint16(p1[2:4]))
	require.Equal(t, ts+960, binary.BigEndian.Uint32(p1[4:8]))
	require.Equal(t, []byte{0x04, 0x05}, p1[12:])

	// Mute republishes Muted=true, updates AudioState, and suppresses WriteOpus.
	require.NoError(t, call.Audio.SetMuted(ctx, true))
	require.True(t, call.Audio.Muted())
	require.True(t, call.Audio.State().Muted)
	mutePub := srv.nextReq(t).GetPublish()
	require.NotNil(t, mutePub)
	require.True(t, mutePub.Tracks[0].Muted)
	require.False(t, call.Audio.WriteOpus([]byte{0x06}, 0))

	// Unmute republishes Muted=false and resumes WriteOpus with next timestamp.
	require.NoError(t, call.Audio.SetMuted(ctx, false))
	require.False(t, call.Audio.Muted())
	unmutePub := srv.nextReq(t).GetPublish()
	require.NotNil(t, unmutePub)
	require.False(t, unmutePub.Tracks[0].Muted)
	require.True(t, call.Audio.WriteOpus([]byte{0x07}, 0))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 3
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	p2 := srv.rtps[2]
	srv.mu.Unlock()
	require.Equal(t, seq+2, binary.BigEndian.Uint16(p2[2:4]))
	require.Equal(t, ts+960+480+960, binary.BigEndian.Uint32(p2[4:8]))

	// Revoking CanPublishAudio via SessionUpdate propagates to State/AudioState.
	sendEv(t, srv.fc, &testSfuEvent{SessionUpdate: &piccolopb.SessionUpdate{
		Grants: &piccolopb.CallGrants{CanPublishAudio: false, CanPublishVideo: true},
	}})
	require.Eventually(t, func() bool {
		st := call.State()
		return st.Grants != nil && !st.Grants.CanPublishAudio && st.Grants.CanPublishVideo && !st.Audio.CanPublish
	}, 2*time.Second, 5*time.Millisecond)

	// Mutating returned Grants snapshot does not corrupt internal state.
	mut := call.State()
	mut.Grants.CanPublishAudio = true
	require.False(t, call.Audio.CanPublish())
	require.False(t, call.State().Grants.CanPublishAudio)

	require.NoError(t, call.Leave(ctx))
	require.Equal(t, StateClosed, call.Connection())

	// OnClosed clears session/self/grants/published state.
	closedSnap := call.State()
	require.Equal(t, StateClosed, closedSnap.Connection)
	require.Empty(t, closedSnap.SessionID)
	require.Zero(t, closedSnap.SelfParticipantID)
	require.Nil(t, closedSnap.Grants)
	require.False(t, closedSnap.Audio.Published)
	require.False(t, closedSnap.Audio.CanPublish)

	stateMu.Lock()
	require.NotEmpty(t, states)
	require.Equal(t, StateClosed, states[len(states)-1].Connection)
	var sawConnecting, sawAttached, sawMuted bool
	for _, s := range states {
		if s.Connection == StateConnecting {
			sawConnecting = true
		}
		if s.Connection == StateAttached {
			sawAttached = true
		}
		if s.Audio.Muted {
			sawMuted = true
		}
	}
	stateMu.Unlock()
	require.True(t, sawConnecting)
	require.True(t, sawAttached)
	require.True(t, sawMuted)
}

func TestCallOnAudioParsesDedupMutesAndPrunes(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-audio",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	var mu sync.Mutex
	var got []InboundAudioPacket
	unsub := call.Audio.OnAudio(func(p InboundAudioPacket) {
		mu.Lock()
		got = append(got, p)
		mu.Unlock()
	})
	defer unsub()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 10, nil,
		&piccolopb.InboundTrack{ReceiverId: 1, ParticipantId: 2, TrackId: 7, Ssrc: 0x2222},
		&piccolopb.InboundTrack{ReceiverId: 2, ParticipantId: 3, TrackId: 8, Ssrc: 0x3333},
	)
	require.NoError(t, <-joinErr)

	partCh := make(chan []ParticipantView, 4)
	unsubPart := call.OnParticipants(func(ps []ParticipantView) { partCh <- ps })
	defer unsubPart()

	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 10, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{
			{
				ParticipantId: 2,
				SessionId:     "bob-s1",
				UserId:        "bob",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   7,
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				}}},
			},
			{
				ParticipantId: 3,
				SessionId:     "carol-s1",
				UserId:        "carol",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   8,
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				}}},
			},
		},
	}})
	select {
	case ps := <-partCh:
		require.Len(t, ps, 2)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for participants callback")
	}
	require.Len(t, call.Participants(), 2)
	require.Len(t, call.State().Participants, 2)

	// Basic parse + dedup.
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 10, 9600, true, []byte{0xf1, 0xf2})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 10, 9600, true, []byte{0xf1, 0xf2}))) // duplicate
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 11, 10560, false, []byte{0xf3})))

	require.Eventually(t, func() bool {
		st := call.Stats()
		return st.RxPackets == 2 && st.DuplicatesDropped == 1
	}, 2*time.Second, 5*time.Millisecond)

	mu.Lock()
	require.Len(t, got, 2)
	require.Equal(t, uint16(10), got[0].Seq)
	require.Equal(t, uint32(9600), got[0].Timestamp)
	require.True(t, got[0].Marker)
	require.Equal(t, uint8(quicmedia.DefaultPayloadType), got[0].PayloadType)
	require.Equal(t, uint32(0x2222), got[0].SSRC)
	require.Equal(t, []byte{0xf1, 0xf2}, got[0].Payload)
	require.NotNil(t, got[0].Participant)
	require.Equal(t, "bob-s1", got[0].Participant.SessionID)
	require.Equal(t, uint32(7), got[0].Route.TrackID)
	require.Equal(t, uint16(11), got[1].Seq)
	require.False(t, got[1].Marker)
	mu.Unlock()

	// Local participant mute: muted bob is dropped while carol passes through.
	call.Audio.SetParticipantMuted("bob-s1", true)
	require.True(t, call.Audio.IsParticipantMuted("bob-s1"))
	require.False(t, call.Audio.IsParticipantMuted("carol-s1"))
	mp := call.Audio.State().MutedParticipants
	require.Equal(t, []string{"bob-s1"}, mp)
	mp[0] = "tampered"
	require.Equal(t, []string{"bob-s1"}, call.Audio.State().MutedParticipants)

	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 12, 11520, false, []byte{0xaa})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x3333, 1, 960, false, []byte{0xbb})))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 3
	}, 2*time.Second, 5*time.Millisecond)
	mu.Lock()
	require.Equal(t, "carol-s1", got[2].Participant.SessionID)
	require.Equal(t, []byte{0xbb}, got[2].Payload)
	mu.Unlock()
	require.Equal(t, uint64(3), call.Stats().RxPackets)

	// Output mute suppresses OnAudio callbacks for everyone, then unmuting resumes delivery.
	call.Audio.SetOutputMuted(true)
	require.True(t, call.Audio.OutputMuted())
	require.True(t, call.Audio.State().OutputMuted)
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x3333, 2, 1920, false, []byte{0xcc})))
	require.Eventually(t, func() bool {
		return call.Stats().RxPackets == 4
	}, 2*time.Second, 5*time.Millisecond)
	mu.Lock()
	require.Len(t, got, 3)
	mu.Unlock()

	call.Audio.SetOutputMuted(false)
	require.False(t, call.Audio.OutputMuted())
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x3333, 3, 2880, false, []byte{0xdd})))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 4
	}, 2*time.Second, 5*time.Millisecond)
	mu.Lock()
	require.Equal(t, []byte{0xdd}, got[3].Payload)
	mu.Unlock()

	// Verify dedup entry exists and is pruned when bob leaves.
	call.mu.Lock()
	_, hasBob := call.dedup[dedupKey{sessionID: "bob-s1", trackID: 7}]
	call.mu.Unlock()
	require.True(t, hasBob)

	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 10, Version: 2, RemovedParticipantIds: []uint32{2, 3},
	}})
	require.Eventually(t, func() bool {
		call.mu.Lock()
		defer call.mu.Unlock()
		return len(call.dedup) == 0 && len(call.Participants()) == 0
	}, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, call.Leave(ctx))
	require.Empty(t, call.Audio.State().MutedParticipants)
}

func TestCallEventsAndFinalStatsOnLeave(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-ev",
		Tokens:        staticToken("tok"),
		StatsInterval: 40 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 10, nil)
	require.NoError(t, <-joinErr)

	// Send handles nil, string, []byte, and JSON struct.
	require.NoError(t, call.Send(ctx, "ping", nil))
	require.NoError(t, call.Send(ctx, "txt", "hello"))
	require.NoError(t, call.Send(ctx, "bin", []byte{1, 2, 3}))
	require.NoError(t, call.Send(ctx, "obj", struct {
		OK bool `json:"ok"`
	}{OK: true}))

	evNil := srv.nextReq(t).GetCustomEvent()
	require.Equal(t, "ping", evNil.Name)
	require.Empty(t, evNil.Data)

	evTxt := srv.nextReq(t).GetCustomEvent()
	require.Equal(t, "txt", evTxt.Name)
	require.Equal(t, []byte("hello"), evTxt.Data)

	evBin := srv.nextReq(t).GetCustomEvent()
	require.Equal(t, "bin", evBin.Name)
	require.Equal(t, []byte{1, 2, 3}, evBin.Data)

	evObj := srv.nextReq(t).GetCustomEvent()
	require.Equal(t, "obj", evObj.Name)
	require.JSONEq(t, `{"ok":true}`, string(evObj.Data))

	// SendUnreliable delivers over FlowEphemeral.
	require.True(t, call.SendUnreliable("cursor", struct {
		X int `json:"x"`
	}{X: 42}))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.ephemerals) == 1
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	eph, err := DecodeCustomEvent(srv.ephemerals[0], false)
	srv.mu.Unlock()
	require.NoError(t, err)
	require.Equal(t, "cursor", eph.Name)
	require.JSONEq(t, `{"x":42}`, string(eph.Data))

	// OnEvent + unsubscribe.
	var mu sync.Mutex
	var rx [][]byte
	unsub := call.OnEvent("chat", func(data []byte) {
		mu.Lock()
		rx = append(rx, data)
		mu.Unlock()
	})
	sendEv(t, srv.fc, &testSfuEvent{CustomEvent: &CustomEvent{Name: "chat", Data: []byte("one")}})
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(rx) == 1
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, []byte("one"), rx[0])

	unsub()
	sendEv(t, srv.fc, &testSfuEvent{CustomEvent: &CustomEvent{Name: "chat", Data: []byte("two")}})
	synced := make(chan struct{})
	call.OnEvent("sync", func([]byte) { close(synced) })
	sendEv(t, srv.fc, &testSfuEvent{CustomEvent: &CustomEvent{Name: "sync"}})
	select {
	case <-synced:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for sync event")
	}
	mu.Lock()
	require.Len(t, rx, 1)
	mu.Unlock()

	// Wait for at least one periodic QST1 stats report, then verify Leave sends Final: true.
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.stats) >= 1
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, call.Leave(ctx))
	require.NoError(t, call.Leave(ctx))

	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		for _, r := range srv.stats {
			if r.Final {
				return true
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)

	st := call.Stats()
	require.Equal(t, StateClosed, st.State)
	require.Equal(t, uint32(1), st.Generation)
	require.Equal(t, QualityUnknown, st.Quality)
}

func TestCallRemoteCloseStopsStatsLoopWithoutLeave(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-remote-close",
		Tokens:        staticToken("tok"),
		StatsInterval: 20 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 10, nil)
	require.NoError(t, <-joinErr)

	call.mu.Lock()
	statsDone := call.statsDone
	call.mu.Unlock()
	require.NotNil(t, statsDone)

	// Terminal server close triggers handleClosed and must stop statsLoop without Leave.
	sendEv(t, srv.fc, &testSfuEvent{Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_CALL_ENDED}})
	select {
	case <-statsDone:
	case <-time.After(2 * time.Second):
		t.Fatal("statsLoop did not exit after remote close")
	}
	require.Equal(t, StateClosed, call.Connection())

	// Calling Leave afterwards is still safe and returns promptly.
	require.NoError(t, call.Leave(ctx))
}

func TestCallSendsAudioBeforeAttached(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:early-audio",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})
	defer func() { _ = call.Leave(context.Background()) }()
	require.False(t, call.Audio.WriteOpus([]byte{0x48, 0x01}, 960), "nothing to send on before Attach")

	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(context.Background()) }()
	att := srv.nextReq(t).GetAttach()
	require.NotNil(t, att)
	require.Len(t, att.GetActiveTracks().GetTracks(), 1)
	ssrc := att.GetActiveTracks().GetTracks()[0].Layers[0].Ssrc

	// The server has not answered: the mic frame must arrive while Join still waits.
	require.Eventually(t, func() bool {
		return call.Audio.WriteOpus([]byte{0x48, 0x02}, 960)
	}, 2*time.Second, time.Millisecond)
	require.Greater(t, call.Client().MaxRTPSize(), 0)
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 1
	}, 2*time.Second, time.Millisecond)
	require.Equal(t, StateConnecting, call.Connection())
	srv.mu.Lock()
	early := srv.rtps[0]
	srv.mu.Unlock()
	require.Equal(t, ssrc, binary.BigEndian.Uint32(early[8:12]))
	earlySeq := binary.BigEndian.Uint16(early[2:4])

	sendEv(t, srv.fc, &testSfuEvent{Attached: &piccolopb.Attached{
		SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1,
		SessionUpdate: &piccolopb.SessionUpdate{Grants: &piccolopb.CallGrants{CanPublishAudio: true}},
	}})
	require.NoError(t, <-joinErr)

	// Sequence numbers continue across Attached.
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x03}, 960))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 2
	}, 2*time.Second, time.Millisecond)
	srv.mu.Lock()
	require.Equal(t, earlySeq+1, binary.BigEndian.Uint16(srv.rtps[1][2:4]))
	srv.mu.Unlock()
}

func TestClientLeaveBeforeAttachedBlocksEarlyRTP(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:early-leave",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(context.Background()) }()
	att := srv.nextReq(t).GetAttach()
	require.NotNil(t, att)
	require.Eventually(t, call.Client().canSendAudio, 2*time.Second, time.Millisecond)

	require.NoError(t, call.Leave(context.Background()))
	require.False(t, call.Client().canSendAudio())
	require.False(t, call.Client().SendRTP([]byte{0x80, quicmedia.DefaultPayloadType, 0, 1, 0, 0, 0, 1, 0, 0, 0, 9, 0xaa}))
	require.False(t, call.Audio.WriteOpus([]byte{0x48, 0x01}, 960))
	_ = <-joinErr
}

func TestCallMutedOrSubscribeOnlySendsNothingBeforeAttached(t *testing.T) {
	for name, publish := range map[string]bool{"muted": true, "subscribe only": false} {
		t.Run(name, func(t *testing.T) {
			cliFC, cliMC, srv := newCallTestServer(t)
			call := NewCall(CallConfig{
				URL:           "wss://sfu.example/signal/v2",
				CallCID:       "default:early-silent",
				Tokens:        staticToken("tok"),
				StatsInterval: -1,
				Audio:         CallAudioConfig{Publish: publish},
				Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
					return cliFC, cliMC, nil
				}),
			})
			defer func() { _ = call.Leave(context.Background()) }()
			if publish {
				require.NoError(t, call.Audio.SetMuted(context.Background(), true))
			}
			joinErr := make(chan error, 1)
			go func() { joinErr <- call.Join(context.Background()) }()
			att := srv.acceptJoin(t, 1, &piccolopb.CallGrants{CanPublishAudio: true})
			if publish {
				require.True(t, att.GetActiveTracks().GetTracks()[0].Muted)
			} else {
				require.Empty(t, att.GetActiveTracks().GetTracks())
			}
			require.False(t, call.Audio.WriteOpus([]byte{0x48, 0x01}, 960))
			require.NoError(t, <-joinErr)
			require.False(t, call.Audio.WriteOpus([]byte{0x48, 0x01}, 960))
		})
	}
}

func TestCallEarlyPublishDeniedClearsPublishedAndPreservesMuteIntent(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:early-denied",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})
	defer func() { _ = call.Leave(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()

	att := srv.nextReq(t).GetAttach()
	require.NotNil(t, att)
	require.Len(t, att.GetActiveTracks().GetTracks(), 1)
	sendEv(t, srv.fc, &testSfuEvent{Attached: &piccolopb.Attached{
		SessionId:   "self-denied",
		ResumeToken: []byte("r-denied"),
		Epoch:       1,
		SessionUpdate: &piccolopb.SessionUpdate{
			Grants: &piccolopb.CallGrants{CanPublishAudio: false},
			RemoteMutes: []*piccolopb.RemoteMute{{
				TrackId: 1,
				Reason:  piccolopb.TrackUnpublishReason_TRACK_UNPUBLISH_REASON_PERMISSION_REVOKED,
			}},
		},
	}})
	require.NoError(t, <-joinErr)

	snap := call.State()
	require.False(t, snap.Audio.CanPublish)
	require.False(t, snap.Audio.Published)
	require.False(t, snap.Audio.Muted, "initial PERMISSION_REVOKED must not sticky-mute user intent")
	require.False(t, call.Audio.WriteOpus([]byte{0x48, 0x01}, 960))
	call.client.mu.Lock()
	require.Empty(t, call.client.tracks, "denied early track must be cleared so reconnects do not re-declare it")
	call.client.mu.Unlock()

	// When later granted CanPublishAudio, SetMuted(false) republishes cleanly.
	sendEv(t, srv.fc, &testSfuEvent{SessionUpdate: &piccolopb.SessionUpdate{
		Grants: &piccolopb.CallGrants{CanPublishAudio: true},
	}})
	require.Eventually(t, call.Audio.CanPublish, 2*time.Second, 5*time.Millisecond)

	unmuteErr := make(chan error, 1)
	go func() { unmuteErr <- call.Audio.SetMuted(ctx, false) }()
	pubReq := srv.nextReq(t).GetPublish()
	require.NotNil(t, pubReq)
	require.Len(t, pubReq.GetTracks(), 1)
	require.False(t, pubReq.GetTracks()[0].Muted)
	require.NoError(t, <-unmuteErr)

	require.True(t, call.State().Audio.Published)
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x02}, 960))
}

func TestCallSetMutedRollbackOnPublishFailure(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-mute-rollback",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 10, nil)
	require.NoError(t, <-joinErr)

	var mu sync.Mutex
	var emitted []CallState
	unsub := call.OnState(func(st CallState) {
		mu.Lock()
		emitted = append(emitted, st)
		mu.Unlock()
	})
	defer unsub()

	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	err := call.Audio.SetMuted(canceledCtx, true)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, call.Audio.Muted())
	require.False(t, call.Audio.State().Muted)

	mu.Lock()
	require.Empty(t, emitted)
	mu.Unlock()

	require.NoError(t, call.Leave(ctx))
}

func TestCallBuildStatsReportIncludesPerTrackPlayedMs(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-rx-stats",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 10, nil,
		&piccolopb.InboundTrack{ReceiverId: 10, ParticipantId: 2, TrackId: 1, Ssrc: 0x2222},
		&piccolopb.InboundTrack{ReceiverId: 20, ParticipantId: 3, TrackId: 1, Ssrc: 0x3333},
	)
	require.NoError(t, <-joinErr)

	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 10, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{
			{
				ParticipantId: 2,
				SessionId:     "bob-s1",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   1,
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				}}},
			},
			{
				ParticipantId: 3,
				SessionId:     "carol-s1",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   1,
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				}}},
			},
		},
	}})
	require.Eventually(t, func() bool {
		return len(call.Participants()) == 2
	}, 2*time.Second, 5*time.Millisecond)

	// Send 3 packets on receiver 10 (with 1 duplicate) and 1 on receiver 20; both share TrackId 1.
	// TOC 0x48 is a valid 20 ms Opus frame (960 samples at 48 kHz).
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 1, 960, false, []byte{0x48, 0x01})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 1, 960, false, []byte{0x48, 0x01})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 2, 1920, false, []byte{0x48, 0x02})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 3, 2880, false, []byte{0x48, 0x03})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x3333, 1, 960, false, []byte{0x48, 0x04})))

	require.Eventually(t, func() bool {
		st := call.Stats()
		return st.RxPackets == 4 && st.DuplicatesDropped == 1
	}, 2*time.Second, 5*time.Millisecond)

	rep := call.buildStatsReport(false)
	require.Len(t, rep.Tracks, 2)
	require.Equal(t, uint32(10), rep.Tracks[0].TrackID)
	require.NotZero(t, rep.Tracks[0].SourceEpoch)
	require.Equal(t, uint32(60), rep.Tracks[0].PlayedMs)
	require.Equal(t, uint32(20), rep.Tracks[1].TrackID)
	require.NotZero(t, rep.Tracks[1].SourceEpoch)
	require.NotEqual(t, rep.Tracks[0].SourceEpoch, rep.Tracks[1].SourceEpoch)
	require.Equal(t, uint32(20), rep.Tracks[1].PlayedMs)

	require.NoError(t, call.Leave(ctx))
}

func TestCallClassifyQualityReconnectingAndHandover(t *testing.T) {
	require.Equal(t, QualityPoor, classifyQuality(StateReconnecting, 0))
	require.Equal(t, QualityPoor, classifyQuality(StateReconnecting, 10*time.Millisecond))
	require.Equal(t, QualityPoor, classifyQuality(StateHandover, 0))
	require.Equal(t, QualityPoor, classifyQuality(StateHandover, 10*time.Millisecond))
	require.Equal(t, QualityUnknown, classifyQuality(StateAttached, 0))
	require.Equal(t, QualityExcellent, classifyQuality(StateAttached, 50*time.Millisecond))
	require.Equal(t, QualityGood, classifyQuality(StateAttached, 150*time.Millisecond))
	require.Equal(t, QualityFair, classifyQuality(StateAttached, 350*time.Millisecond))
	require.Equal(t, QualityPoor, classifyQuality(StateAttached, 600*time.Millisecond))
}

func TestCallOnAudioIsolatesSubscribers(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:call-audio-iso",
		Tokens:        staticToken("tok"),
		StatsInterval: -1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 10, nil, &piccolopb.InboundTrack{
		ReceiverId: 1, ParticipantId: 2, TrackId: 7, Ssrc: 0x2222,
	})
	require.NoError(t, <-joinErr)

	ch1 := make(chan []byte, 1)
	ch2 := make(chan []byte, 1)
	unsub1 := call.Audio.OnAudio(func(p InboundAudioPacket) {
		cp := append([]byte(nil), p.Payload...)
		p.Payload[0] = 0xff
		ch1 <- cp
	})
	defer unsub1()
	unsub2 := call.Audio.OnAudio(func(p InboundAudioPacket) {
		ch2 <- p.Payload
	})
	defer unsub2()

	require.True(t, srv.mc.SendRTP(makeAudioRTP(0x2222, 1, 960, false, []byte{0x11, 0x22})))
	select {
	case got1 := <-ch1:
		require.Equal(t, []byte{0x11, 0x22}, got1)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for subscriber 1")
	}
	select {
	case got2 := <-ch2:
		require.Equal(t, []byte{0x11, 0x22}, got2)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for subscriber 2")
	}

	require.NoError(t, call.Leave(ctx))
}

func TestCallSessionUpdateAppliesRemoteMuteAndPause(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		CallCID:       "default:mute-test",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
		Audio: CallAudioConfig{Publish: true, TrackID: 1, SSRC: 0x2222},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 11, nil)
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	sendEv(t, srv.fc, &testSfuEvent{SessionUpdate: &piccolopb.SessionUpdate{
		RemoteMutes: []*piccolopb.RemoteMute{{TrackId: 1}},
	}})
	require.Eventually(t, call.Audio.Muted, 2*time.Second, 5*time.Millisecond)
	require.False(t, call.Audio.WriteOpus([]byte{0x01, 0x02}, 960))

	sendEv(t, srv.fc, &testSfuEvent{SessionUpdate: &piccolopb.SessionUpdate{
		PublishOptions: &piccolopb.PublishOptionList{
			PublishOptions: []*piccolopb.PublishOption{{TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Paused: false}},
		},
	}})
	require.Eventually(t, func() bool { return !call.Audio.Muted() }, 2*time.Second, 5*time.Millisecond)
}

type quicLabelConn struct {
	ReliableConn
}

func (quicLabelConn) Transport() string { return "quic" }

func TestCallREDRTXDefaultsOptOutAndNACKRetransmit(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:red-rtx-go",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	att := srv.acceptJoin(t, 20, &piccolopb.CallGrants{CanPublishAudio: true})
	require.Len(t, att.GetActiveTracks().GetTracks(), 1)
	tr := att.GetActiveTracks().GetTracks()[0]
	require.Equal(t, uint32(quicmedia.REDPayloadType), tr.Encodings[0].RedPayloadType)
	require.Equal(t, uint32(quicmedia.RTXPayloadType), tr.Encodings[0].RtxPayloadType)
	primarySSRC := tr.Layers[0].Ssrc
	rtxSSRC := tr.Layers[0].RtxSsrc
	require.NotZero(t, primarySSRC)
	require.NotZero(t, rtxSSRC)
	require.NotEqual(t, primarySSRC, rtxSSRC)
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	// Clean QUIC link emits plain primary Opus (adaptive RED depth 0).
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x01, 0x02}, 960))
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x03, 0x04}, 960))
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x05, 0x06}, 960))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 3
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	p0, p1, p2 := srv.rtps[0], srv.rtps[1], srv.rtps[2]
	srv.mu.Unlock()
	require.Equal(t, uint8(quicmedia.DefaultPayloadType), p0[1]&0x7f)
	require.Equal(t, uint8(quicmedia.DefaultPayloadType), p1[1]&0x7f)
	require.Equal(t, uint8(quicmedia.DefaultPayloadType), p2[1]&0x7f)

	// Request the second packet and verify its original sequence in RTX.
	seq := binary.BigEndian.Uint16(p0[2:4])
	require.Equal(t, uint32(48000), call.Audio.OpusBitrate(48000))
	nackCompound, err := quicmedia.BuildNACKCompound(0x777, primarySSRC, []uint16{seq + 1})
	require.NoError(t, err)
	require.True(t, srv.mc.SendRTCP(nackCompound))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 4
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	rtxPkt := srv.rtps[3]
	srv.mu.Unlock()
	require.Equal(t, uint8(quicmedia.RTXPayloadType), rtxPkt[1]&0x7f)
	require.Equal(t, rtxSSRC, binary.BigEndian.Uint32(rtxPkt[8:12]))
	var unpackedBuf [quicmedia.MaxRTPDatagram]byte
	unpacked, origSeq, ok := quicmedia.UnpackRTXInto(unpackedBuf[:0], rtxPkt, primarySSRC, quicmedia.DefaultPayloadType)
	require.True(t, ok)
	require.Equal(t, seq+1, origSeq)
	require.Equal(t, []byte{0x48, 0x03, 0x04}, unpacked[12:])

	// Immediate duplicate NACK for seq+1 inside 40ms cooldown must not resend RTX.
	dupNack, err := quicmedia.BuildNACKCompound(0x777, primarySSRC, []uint16{seq + 1})
	require.NoError(t, err)
	require.True(t, srv.mc.SendRTCP(dupNack))
	require.Never(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) > 4
	}, 25*time.Millisecond, 5*time.Millisecond)

	require.Equal(t, uint32(36000), call.Audio.OpusBitrate(48000))
	// Next frame packs RED depth 1 (n-1, n).
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x07, 0x08}, 960))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 5
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	p3 := srv.rtps[4]
	srv.mu.Unlock()
	require.Equal(t, uint8(quicmedia.REDPayloadType), p3[1]&0x7f)
	split1 := quicmedia.SplitRED(p3, quicmedia.DefaultPayloadType)
	require.Len(t, split1, 2)
	require.Equal(t, []byte{0x48, 0x05, 0x06}, split1[0][12:])
	require.Equal(t, []byte{0x48, 0x07, 0x08}, split1[1][12:])

	// Burst NACK of 3 unique unseen sequences escalates RED to depth 3 (n-3, n-2, n-1, n).
	burstNack, err := quicmedia.BuildNACKCompound(0x777, primarySSRC, []uint16{seq, seq + 2, seq + 3})
	require.NoError(t, err)
	require.True(t, srv.mc.SendRTCP(burstNack))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 8
	}, 2*time.Second, 5*time.Millisecond)
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x09, 0x0a}, 960))
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 9
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	p4 := srv.rtps[8]
	srv.mu.Unlock()
	require.Equal(t, uint8(quicmedia.REDPayloadType), p4[1]&0x7f)
	require.Equal(t, uint32(24000), call.Audio.OpusBitrate(48000))
	split2 := quicmedia.SplitRED(p4, quicmedia.DefaultPayloadType)
	require.Len(t, split2, 4)
	require.Equal(t, []byte{0x48, 0x03, 0x04}, split2[0][12:])
	require.Equal(t, []byte{0x48, 0x05, 0x06}, split2[1][12:])
	require.Equal(t, []byte{0x48, 0x07, 0x08}, split2[2][12:])
	require.Equal(t, []byte{0x48, 0x09, 0x0a}, split2[3][12:])

	// Opt-out disables advertising and RED packing.
	cliFC2, cliMC2, srv2 := newCallTestServer(t)
	call2 := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:red-rtx-off",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true, DisableRED: true, DisableRTX: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC2}, cliMC2, nil
		}),
	})
	joinErr2 := make(chan error, 1)
	go func() { joinErr2 <- call2.Join(ctx) }()
	att2 := srv2.acceptJoin(t, 21, &piccolopb.CallGrants{CanPublishAudio: true})
	tracks2 := att2.GetActiveTracks().GetTracks()
	require.Len(t, tracks2, 1)
	require.Zero(t, tracks2[0].Encodings[0].RedPayloadType)
	require.Zero(t, tracks2[0].Encodings[0].RtxPayloadType)
	require.Zero(t, tracks2[0].Layers[0].RtxSsrc)
	require.NoError(t, <-joinErr2)
	defer call2.Leave(context.Background())
	require.True(t, call2.Audio.WriteOpus([]byte{0x48, 0xaa, 0x01}, 960))
	require.True(t, call2.Audio.WriteOpus([]byte{0x48, 0xbb, 0x01}, 960))
	require.Eventually(t, func() bool {
		srv2.mu.Lock()
		defer srv2.mu.Unlock()
		return len(srv2.rtps) == 2
	}, 2*time.Second, 5*time.Millisecond)
	srv2.mu.Lock()
	require.Equal(t, uint8(quicmedia.DefaultPayloadType), srv2.rtps[1][1]&0x7f)
	srv2.mu.Unlock()
}

type rtcpCaptureSink struct {
	mu   sync.Mutex
	nack []uint16
}

func (s *rtcpCaptureSink) OnRTP([]byte)                    {}
func (s *rtcpCaptureSink) OnStats(quicmedia.StatsSnapshot) {}
func (s *rtcpCaptureSink) OnRTCP(pkts []rtcp.Packet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range pkts {
		n, ok := p.(*rtcp.TransportLayerNack)
		if !ok {
			continue
		}
		for _, pair := range n.Nacks {
			pair.Range(func(seq uint16) bool {
				s.nack = append(s.nack, seq)
				return true
			})
		}
	}
}

func TestCallInboundRTXAndREDAlwaysActiveWhenListenerOnly(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	rtcpCap := &rtcpCaptureSink{}
	srv.mc.SetSink(rtcpCap, 1)

	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:rx-always-on",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false, DisableRED: true, DisableRTX: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})

	var rxMu sync.Mutex
	var got []InboundAudioPacket
	call.Audio.OnAudio(func(p InboundAudioPacket) {
		rxMu.Lock()
		got = append(got, p)
		rxMu.Unlock()
	})

	const primarySSRC uint32 = 0x11223344
	const rtxSSRC uint32 = 0x11223345
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 30, nil, &piccolopb.InboundTrack{
		ReceiverId: 10, ParticipantId: 2, TrackId: 1, Ssrc: primarySSRC, RtxSsrc: rtxSSRC,
	})
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 30, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "aria", SessionId: "aria-sess",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    uint32(quicmedia.DefaultPayloadType),
					RedPayloadType: uint32(quicmedia.REDPayloadType),
					RtxPayloadType: uint32(quicmedia.RTXPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: primarySSRC, RtxSsrc: rtxSSRC}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(rtxSSRC, quicmedia.RTXPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	// Send seq 1 and seq 3 -> triggers NACK for primary seq 2 over QUIC.
	require.True(t, srv.mc.SendRTP(makeAudioRTP(primarySSRC, 1, 960, false, []byte{1})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(primarySSRC, 3, 2880, false, []byte{3})))
	require.Eventually(t, func() bool {
		rtcpCap.mu.Lock()
		defer rtcpCap.mu.Unlock()
		return len(rtcpCap.nack) > 0
	}, 2*time.Second, 5*time.Millisecond)
	rtcpCap.mu.Lock()
	require.Equal(t, []uint16{2}, rtcpCap.nack)
	rtcpCap.mu.Unlock()

	// Deliver RTX for seq 2 twice -> unwrapped once, duplicate dropped.
	var rtxBuf [quicmedia.MaxRTPDatagram]byte
	rtx2, ok := quicmedia.PackRTXInto(rtxBuf[:0], quicmedia.RTXPayloadType, false, 50, 1920, rtxSSRC, 2, []byte{2})
	require.True(t, ok)
	require.True(t, srv.mc.SendRTP(rtx2))
	require.True(t, srv.mc.SendRTP(rtx2))

	// Deliver RED carrying recovered seq 4 + primary seq 5 twice -> delivered once each.
	var redBuf [quicmedia.MaxRTPDatagram]byte
	red5, ok := quicmedia.PackREDInto(redBuf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 5, 4800, primarySSRC, 3840, []byte{4}, []byte{5})
	require.True(t, ok)
	require.True(t, srv.mc.SendRTP(red5))
	require.True(t, srv.mc.SendRTP(red5))

	require.Eventually(t, func() bool {
		rxMu.Lock()
		defer rxMu.Unlock()
		return len(got) == 5 && call.Stats().DuplicatesDropped >= 2
	}, 2*time.Second, 5*time.Millisecond)

	rxMu.Lock()
	seqs := make([]uint16, 0, len(got))
	for _, p := range got {
		require.Equal(t, primarySSRC, p.SSRC)
		require.False(t, p.Route.IsRTX)
		require.False(t, p.Route.IsRED)
		seqs = append(seqs, p.Seq)
	}
	rxMu.Unlock()
	require.Equal(t, []uint16{1, 3, 2, 4, 5}, seqs)
	// No spurious NACK for RED-recovered seq 4.
	rtcpCap.mu.Lock()
	require.Equal(t, []uint16{2}, rtcpCap.nack)
	rtcpCap.mu.Unlock()
}

func TestCallMutedParticipantDoesNotEmitNACK(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	rtcpCap := &rtcpCaptureSink{}
	srv.mc.SetSink(rtcpCap, 1)

	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:muted-no-nack",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})

	const primarySSRC uint32 = 0x22334455
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 40, nil, &piccolopb.InboundTrack{
		ReceiverId: 11, ParticipantId: 2, TrackId: 1, Ssrc: primarySSRC,
	})
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 40, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "aria", SessionId: "aria-muted",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: uint32(quicmedia.DefaultPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: primarySSRC}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(primarySSRC, quicmedia.DefaultPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	call.Audio.SetParticipantMuted("aria-muted", true)
	require.True(t, srv.mc.SendRTP(makeAudioRTP(primarySSRC, 1, 960, false, []byte{1})))
	require.True(t, srv.mc.SendRTP(makeAudioRTP(primarySSRC, 3, 2880, false, []byte{3})))
	time.Sleep(100 * time.Millisecond)

	rtcpCap.mu.Lock()
	defer rtcpCap.mu.Unlock()
	require.Empty(t, rtcpCap.nack, "locally muted participant must not trigger outbound NACKs")
}

func TestCallQST1PacketsLostRecoveryAndImmutableSourceEpoch(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:qst1-loss",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})
	const primarySSRC uint32 = 0x44556677
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 50, nil, &piccolopb.InboundTrack{
		ReceiverId: 12, ParticipantId: 2, TrackId: 1, Ssrc: primarySSRC,
	})
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 50, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "s-bob",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: uint32(quicmedia.DefaultPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: primarySSRC}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(primarySSRC, quicmedia.DefaultPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	// Receive seq 1, 2, 5 -> 2 lost (3, 4).
	route, _ := call.Client().ResolveSSRCMedia(primarySSRC, quicmedia.DefaultPayloadType)
	for _, seq := range []uint16{1, 2, 5} {
		call.deliverAudioRTPWithNack(route, makeAudioRTP(primarySSRC, seq, uint32(seq)*960, false, []byte{byte(seq)}), primarySSRC, seq, uint32(seq)*960, quicmedia.DefaultPayloadType, false, false, false, quicmedia.AudioLevelExt{}, false, false)
	}
	r1 := call.buildStatsReport(false)
	require.Len(t, r1.Tracks, 1)
	require.Equal(t, uint32(60), r1.Tracks[0].PlayedMs)
	require.Equal(t, uint32(2), r1.Tracks[0].PacketsLost)
	require.Equal(t, uint32(0), r1.Tracks[0].PacketsRecovered)
	epoch1 := r1.Tracks[0].SourceEpoch
	require.NotZero(t, epoch1)

	// Recover seq 3 -> lost drops to 1, recovered becomes 1, sourceEpoch stays immutable even after store epoch change.
	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 51, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "s-bob",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: uint32(quicmedia.DefaultPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: primarySSRC}},
			}}},
		}},
	}})
	call.deliverAudioRTPWithNack(route, makeAudioRTP(primarySSRC, 3, 3*960, false, []byte{3}), primarySSRC, 3, 3*960, quicmedia.DefaultPayloadType, false, true, false, quicmedia.AudioLevelExt{}, false, false)
	r2 := call.buildStatsReport(false)
	require.Len(t, r2.Tracks, 1)
	require.Equal(t, uint32(80), r2.Tracks[0].PlayedMs)
	require.Equal(t, uint32(1), r2.Tracks[0].PacketsLost)
	require.Equal(t, uint32(1), r2.Tracks[0].PacketsRecovered)
	require.Equal(t, epoch1, r2.Tracks[0].SourceEpoch)
}

func TestCallStateStoreZeroAllocHelpers(t *testing.T) {
	store := NewCallStateStore()
	committed, _ := store.Apply(&piccolopb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 7, UserId: "alice", SessionId: "sess-alice",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 3, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0xdeadbeef}},
			}}},
		}},
	})
	require.True(t, committed)
	require.Equal(t, "sess-alice", store.ParticipantSessionID(7))
	require.Equal(t, "", store.ParticipantSessionID(999))
	require.Equal(t, "", store.ParticipantSessionID(0))
	ssrc, pt := store.ResolveTrackPrimary(7, 3)
	require.Equal(t, uint32(0xdeadbeef), ssrc)
	require.Equal(t, uint8(111), pt)
	ssrc, pt = store.ResolveTrackPrimary(7, 99)
	require.Zero(t, ssrc)
	require.Zero(t, pt)
}

func TestCallDisableDTXDefaultAndOptOut(t *testing.T) {
	cDefault := NewCall(CallConfig{URL: "wss://sfu.example/signal/v2", Audio: CallAudioConfig{Publish: true}})
	require.True(t, cDefault.audioTrack(false).Encodings[0].Dtx, "DTX should default to enabled")

	cDisabled := NewCall(CallConfig{URL: "wss://sfu.example/signal/v2", Audio: CallAudioConfig{Publish: true, DisableDTX: true}})
	require.False(t, cDisabled.audioTrack(false).Encodings[0].Dtx, "DisableDTX should disable DTX")
}

func TestCallStartStatsLoopIgnoredAfterClose(t *testing.T) {
	c := NewCall(CallConfig{
		URL:           "wss://sfu.example/signal/v2",
		StatsInterval: 10 * time.Millisecond,
	})
	c.handleClosed()
	c.startStatsLoop()
	c.mu.Lock()
	started := c.statsStarted
	c.mu.Unlock()
	require.False(t, started, "startStatsLoop must not start after handleClosed")
}

func TestCallBuildStatsReportShedsTrailingTracksToFitMaxStatsFrame(t *testing.T) {
	c := NewCall(CallConfig{URL: "wss://sfu.example/signal/v2", StatsInterval: -1})
	c.mu.Lock()
	for i := range quicmedia.MaxStatsTracks {
		id := uint32(0xffffffff - i)
		c.rxTracks[id] = &callRxTrack{
			trackID:       id,
			sourceEpoch:   0xffffffff,
			packets:       0x03333334,
			playedSamples: 0x03333334 * 960, // 20 ms/packet -> 0x40000010 ms (8-byte quicvarint)
			recovered:     0x40000000,       // 8-byte quicvarint
			baseExtSeq:    0,
			maxExtSeq:     0x7fffffff, // lost = 0x7fffffff - packets (8-byte quicvarint)
			participantID: uint32(i + 1),
		}
	}
	c.mu.Unlock()

	report := c.buildStatsReport(false)
	require.Less(t, len(report.Tracks), quicmedia.MaxStatsTracks, "oversized QST1 tracks should be shed")
	raw, err := quicmedia.AppendStatsReport(nil, report)
	require.NoError(t, err)
	require.LessOrEqual(t, len(raw), quicmedia.MaxStatsFrame)
}

func TestCallRxTracksFallbackKeyedByPrimarySSRC(t *testing.T) {
	c := NewCall(CallConfig{URL: "wss://sfu.example/signal/v2", StatsInterval: -1})
	const (
		ssrcA uint32 = 0x10100001
		ssrcB uint32 = 0x20200002
	)
	rA := ResolvedMediaRoute{ParticipantID: 1, TrackID: 1, ReceiverID: 0}
	rB := ResolvedMediaRoute{ParticipantID: 2, TrackID: 1, ReceiverID: 0}
	c.deliverAudioRTPWithNack(rA, makeAudioRTP(ssrcA, 1, 960, false, []byte{1}), ssrcA, 1, 960, quicmedia.DefaultPayloadType, false, false, false, quicmedia.AudioLevelExt{}, false, false)
	c.deliverAudioRTPWithNack(rB, makeAudioRTP(ssrcB, 1, 960, false, []byte{2}), ssrcB, 1, 960, quicmedia.DefaultPayloadType, false, false, false, quicmedia.AudioLevelExt{}, false, false)

	report := c.buildStatsReport(false)
	require.Len(t, report.Tracks, 2, "participants with ReceiverID=0 and TrackID=1 must not collide in rxTracks")
	require.Equal(t, ssrcA, report.Tracks[0].TrackID)
	require.Equal(t, ssrcB, report.Tracks[1].TrackID)
}

func TestCallMutedParticipantSkipsREDNackTracking(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:muted-red-nack",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 30, &piccolopb.CallGrants{CanPublishAudio: true})
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	const bobSSRC uint32 = 0x55550001
	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 30, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "s-bob",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    uint32(quicmedia.DefaultPayloadType),
					RedPayloadType: uint32(quicmedia.REDPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: bobSSRC}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(bobSSRC, quicmedia.REDPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	call.Audio.SetParticipantMuted("s-bob", true)

	var redBuf [quicmedia.MaxRTPDatagram]byte
	p1, ok := quicmedia.PackREDInto(redBuf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 10, 9600, bobSSRC, 9600-960, []byte{1}, []byte{2})
	require.True(t, ok)
	call.handleRTP(p1)
	// Gap (missing 11..13) while s-bob is muted must not track NACKs or send RTCP.
	p14, ok := quicmedia.PackREDInto(redBuf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 14, 13440, bobSSRC, 12480, []byte{3}, []byte{4})
	require.True(t, ok)
	call.handleRTP(p14)

	call.mu.Lock()
	_, tracked := call.nackTrackers[bobSSRC]
	call.mu.Unlock()
	require.False(t, tracked, "muted participant must not allocate NACK tracker for RED")
	require.Never(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtcps) > 0
	}, 120*time.Millisecond, 10*time.Millisecond, "muted participant must not emit RTCP NACKs for RED")
}

func TestWriteVarintFrameRejectsOversizedPayload(t *testing.T) {
	var buf bytes.Buffer
	err := WriteVarintFrame(&buf, make([]byte, MaxMessageBytes+1))
	require.ErrorIs(t, err, ErrInvalid)
	require.Empty(t, buf.Bytes())
}

func TestCallDedupMapIsBounded(t *testing.T) {
	call := NewCall(CallConfig{URL: "wss://example.invalid/signal/v2"})
	pkt := []byte{0x80, 111, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0xaa}
	for i := uint32(1); i <= maxDedupEntries+50; i++ {
		call.deliverAudioRTPWithNack(
			ResolvedMediaRoute{ParticipantID: i, TrackID: 1, Codec: piccolopb.CodecId_CODEC_ID_OPUS, PayloadType: 111},
			pkt, i, 1, 1, 111, false, false, true, quicmedia.AudioLevelExt{}, false, false,
		)
	}
	call.mu.Lock()
	defer call.mu.Unlock()
	require.LessOrEqual(t, len(call.dedup), maxDedupEntries)
}

func TestCallStatsRestartAndEviction(t *testing.T) {
	c := NewCall(CallConfig{})
	receive := func(id uint32, seq uint16) {
		c.deliverAudioRTPWithNack(ResolvedMediaRoute{ParticipantID: id, TrackID: 1}, nil, id, seq, 0, 111, false, false, true, quicmedia.AudioLevelExt{}, false, false)
	}
	for i := uint32(1); i <= quicmedia.MaxStatsTracks; i++ {
		receive(i, 65535)
	}
	receive(1, 1)
	tracks := c.buildStatsReport(false).Tracks
	require.Equal(t, uint32(1), tracks[0].PacketsLost)
	// First jumped packet only arms restart detection without rotating epoch or resetting stats.
	receive(1, 5000)
	pending := c.buildStatsReport(false).Tracks
	require.Equal(t, tracks[0].SourceEpoch, pending[0].SourceEpoch)
	require.Equal(t, tracks[0].PlayedMs, pending[0].PlayedMs)
	require.Equal(t, tracks[0].PacketsLost, pending[0].PacketsLost)
	// Second consecutive packet confirms restart and rotates sourceEpoch.
	receive(1, 5001)
	next := c.buildStatsReport(false).Tracks
	require.NotEqual(t, tracks[0].SourceEpoch, next[0].SourceEpoch)
	require.Equal(t, uint32(20), next[0].PlayedMs)
	require.Zero(t, next[0].PacketsLost)
	receive(quicmedia.MaxStatsTracks+1, 1)
	next = c.buildStatsReport(false).Tracks
	require.Len(t, next, quicmedia.MaxStatsTracks)
	require.Equal(t, uint32(1), next[0].TrackID)
	require.Equal(t, uint32(3), next[1].TrackID)
	require.Equal(t, uint32(quicmedia.MaxStatsTracks+1), next[len(next)-1].TrackID)
}

func TestReadVarintFrameRejectsNonMinimalEncoding(t *testing.T) {
	// Non-minimal LEB128 encoding of length 1: 0x81 0x00 followed by 1 byte payload.
	_, err := ReadVarintFrame(bufio.NewReader(bytes.NewReader([]byte{0x81, 0x00, 0x42})), nil)
	require.Error(t, err)
	// Canonical encoding succeeds.
	frame, err := ReadVarintFrame(bufio.NewReader(bytes.NewReader([]byte{0x01, 0x42})), nil)
	require.NoError(t, err)
	require.Equal(t, []byte{0x42}, frame)
}

func TestCallDTXSuppressesRepeatedOneByteFramesAndClearsRED(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:dtx",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 30, &piccolopb.CallGrants{CanPublishAudio: true})
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x01, 0x02}, 960))
	require.True(t, call.Audio.WriteOpus([]byte{0x48}, 960))  // first 1-byte DTX emitted, clears RED
	require.False(t, call.Audio.WriteOpus([]byte{0x48}, 960)) // repeated 1-byte DTX suppressed
	call.mu.Lock()
	require.Zero(t, call.txPrevLen)
	require.True(t, call.inDTXSilence)
	call.mu.Unlock()
	require.True(t, call.Audio.WriteOpus([]byte{0x48, 0x03, 0x04}, 960))
	call.mu.Lock()
	require.False(t, call.inDTXSilence)
	require.False(t, call.nextMarker)
	require.Equal(t, 1, call.txPrevLen)
	call.mu.Unlock()
	require.Eventually(t, func() bool {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		return len(srv.rtps) == 3
	}, 2*time.Second, 5*time.Millisecond)
	srv.mu.Lock()
	pkt1, pkt2, pkt3 := srv.rtps[0], srv.rtps[1], srv.rtps[2]
	srv.mu.Unlock()
	require.Equal(t, uint8(0), pkt1[1]&0x80)
	require.Equal(t, uint8(0), pkt2[1]&0x80)
	require.NotEqual(t, uint8(0), pkt3[1]&0x80)
}

func TestCallREDSkipsRedundantBlockLongerThanTSOffset(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:red-duration",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 31, nil)
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	var delivered []uint16
	var delMu sync.Mutex
	call.Audio.OnAudio(func(p InboundAudioPacket) {
		delMu.Lock()
		delivered = append(delivered, p.Seq)
		delMu.Unlock()
	})
	const bobSSRC uint32 = 0x55667788
	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 31, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "s-bob",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    uint32(quicmedia.DefaultPayloadType),
					RedPayloadType: uint32(quicmedia.REDPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: bobSSRC}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(bobSSRC, quicmedia.REDPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	// TOC 0x0a = SILK NB 20ms, 2 frames -> 1920 samples (40ms) at ts_offset=960 (20ms).
	var buf [quicmedia.MaxRTPDatagram]byte
	red, ok := quicmedia.PackREDInto(buf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 10, 9600, bobSSRC, 9600-960, []byte{0x0a, 0x01, 0x02}, []byte{0x08, 0x03, 0x04})
	require.True(t, ok)
	call.handleRTP(red)

	delMu.Lock()
	require.Equal(t, []uint16{10}, delivered)
	delMu.Unlock()
	tracks := call.buildStatsReport(false).Tracks
	require.Len(t, tracks, 1)
	require.Zero(t, tracks[0].PacketsRecovered)
}

func TestReadCanonicalUvarintUnexpectedEOF(t *testing.T) {
	_, err := ReadVarintFrame(bufio.NewReader(bytes.NewReader([]byte{0x81})), nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestCallSourceRestartProbationDoesNotBlackhole(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:restart-probation",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return quicLabelConn{ReliableConn: cliFC}, cliMC, nil
		}),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 32, nil)
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	var delivered []uint16
	var delMu sync.Mutex
	call.Audio.OnAudio(func(p InboundAudioPacket) {
		delMu.Lock()
		delivered = append(delivered, p.Seq)
		delMu.Unlock()
	})
	const bobSSRC uint32 = 0x55667799
	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 32, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "s-bob",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: uint32(quicmedia.DefaultPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: bobSSRC}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(bobSSRC, quicmedia.DefaultPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	makeRTP := func(seq uint16, ts uint32) []byte {
		pkt := make([]byte, quicmedia.MinRTP+3)
		pkt[0], pkt[1] = 0x80, quicmedia.DefaultPayloadType
		binary.BigEndian.PutUint16(pkt[2:4], seq)
		binary.BigEndian.PutUint32(pkt[4:8], ts)
		binary.BigEndian.PutUint32(pkt[8:12], bobSSRC)
		pkt[12] = 0x48
		return pkt
	}
	call.handleRTP(makeRTP(10, 9600))
	// A single stray jump of +3001 must be dropped without blackholing seq 11.
	call.handleRTP(makeRTP(3011, 9600+3001*960))
	call.handleRTP(makeRTP(11, 10560))
	// Two consecutive jumped packets confirm a source restart.
	call.handleRTP(makeRTP(4011, 50000))
	call.handleRTP(makeRTP(4012, 50960))

	delMu.Lock()
	require.Equal(t, []uint16{10, 11, 4012}, delivered)
	delMu.Unlock()
}

func TestCallCustomEventClonesForEarlierSubscribers(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:ce-clone",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 40, nil)
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	var secondSeen []byte
	call.OnEvent("ping", func(data []byte) {
		data[0] = 0xff
	})
	call.OnEvent("ping", func(data []byte) {
		secondSeen = append([]byte(nil), data...)
	})
	call.handleCustomEvent(CustomEvent{Name: "ping", Data: []byte{1, 2, 3}})
	require.Equal(t, []byte{1, 2, 3}, secondSeen)
}

func TestCallQST1AccumulatesActualOpusDuration(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:qst1-dur",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: false},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return cliFC, cliMC, nil
		}),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joinErr := make(chan error, 1)
	go func() { joinErr <- call.Join(ctx) }()
	srv.acceptJoin(t, 41, nil)
	require.NoError(t, <-joinErr)
	defer call.Leave(context.Background())

	const ssrc uint32 = 0x11223344
	sendEv(t, srv.fc, &testSfuEvent{CallState: &piccolopb.CallState{
		Epoch: 41, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "s-bob",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: uint32(quicmedia.DefaultPayloadType),
				}},
				Layers: []*piccolopb.Layer{{Ssrc: ssrc}},
			}}},
		}},
	}})
	require.Eventually(t, func() bool {
		_, ok := call.Client().ResolveSSRCMedia(ssrc, quicmedia.DefaultPayloadType)
		return ok
	}, 2*time.Second, 5*time.Millisecond)

	// Opus TOC 0x40 (config 8, code 0) = 10ms SILK/WB frame (480 samples at 48 kHz).
	for i := range 10 {
		pkt := make([]byte, quicmedia.MinRTP+3)
		pkt[0], pkt[1] = 0x80, quicmedia.DefaultPayloadType
		binary.BigEndian.PutUint16(pkt[2:4], uint16(i+1))
		binary.BigEndian.PutUint32(pkt[4:8], uint32(i*480))
		binary.BigEndian.PutUint32(pkt[8:12], ssrc)
		pkt[12] = 0x40
		pkt[13] = 0xaa
		pkt[14] = 0xbb
		call.handleRTP(pkt)
	}
	report := call.buildStatsReport(false)
	require.Len(t, report.Tracks, 1)
	require.Equal(t, uint32(100), report.Tracks[0].PlayedMs)
}

func TestCallDrainingRouteResolvesEpoch1IdentityAndRTXPrimary(t *testing.T) {
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:draining-ctx",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	// Epoch 1 state -> snapshot into drainingRoutes.
	const (
		pid       uint32 = 2
		tid       uint32 = 7
		rxID      uint32 = 1
		e1Primary uint32 = 0x1111
		e1RTX     uint32 = 0x1112
		e2Primary uint32 = 0x2222
		e2RTX     uint32 = 0x2223
	)
	call.client.store.ApplyAttachedSession(1, "self-1", &piccolopb.InboundTracks{
		IsSnapshot: true,
		Tracks: []*piccolopb.InboundTrack{{
			ReceiverId: rxID, ParticipantId: pid, TrackId: tid, Ssrc: e1Primary, RtxSsrc: e1RTX,
		}},
	})
	call.client.store.Apply(&piccolopb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: pid, UserId: "u1", SessionId: "epoch1-sess",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: tid, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    111,
					RtxPayloadType: 112,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: e1Primary}},
			}}},
		}},
	})
	drainingSnap := call.client.store.snapshotRoutes()

	// Advance live store to epoch 2 reusing the exact same ParticipantID and ReceiverID.
	call.client.store.ApplyAttachedSession(2, "self-2", &piccolopb.InboundTracks{
		IsSnapshot: true,
		Tracks: []*piccolopb.InboundTrack{{
			ReceiverId: rxID, ParticipantId: pid, TrackId: tid, Ssrc: e2Primary, RtxSsrc: e2RTX,
		}},
	})
	call.client.store.Apply(&piccolopb.CallState{
		Epoch: 2, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: pid, UserId: "u2", SessionId: "epoch2-sess",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: tid, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    111,
					RtxPayloadType: 112,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: e2Primary}},
			}}},
		}},
	})

	call.client.mu.Lock()
	call.client.drainingLnk = &clientLink{}
	call.client.drainingRoutes = drainingSnap
	call.client.drainingActive.Store(true)
	call.client.mu.Unlock()

	var got []InboundAudioPacket
	call.Audio.OnAudio(func(p InboundAudioPacket) {
		got = append(got, p)
	})

	// Build an RTX packet carrying OSN=42 on epoch 1's draining RTX SSRC.
	var rtxPkt [quicmedia.MinRTP + 5]byte
	rtxPkt[0], rtxPkt[1] = 0x80, 112
	binary.BigEndian.PutUint16(rtxPkt[2:4], 900)
	binary.BigEndian.PutUint32(rtxPkt[4:8], 42*960)
	binary.BigEndian.PutUint32(rtxPkt[8:12], e1RTX)
	binary.BigEndian.PutUint16(rtxPkt[12:14], 42)
	rtxPkt[14], rtxPkt[15], rtxPkt[16] = 0x48, 0x01, 0x02

	call.handleRTP(rtxPkt[:])
	require.Len(t, got, 1)
	require.Equal(t, e1Primary, got[0].SSRC, "draining RTX must unpack to epoch 1 primary SSRC")
	require.Equal(t, uint16(42), got[0].Seq)
	require.NotNil(t, got[0].Participant)
	require.Equal(t, "epoch1-sess", got[0].Participant.SessionID, "draining packet must use epoch 1 sessionID")
}

func TestCallDuplicateJoinReturnsErrInvalid(t *testing.T) {
	cliFC, cliMC, srv := newCallTestServer(t)
	dialStarted := make(chan struct{})
	allowDial := make(chan struct{})
	var dialCount atomic.Int32
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:dup-join",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
		Audio:         CallAudioConfig{Publish: true},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dialCount.Add(1) == 1 {
				close(dialStarted)
				<-allowDial
			}
			return cliFC, cliMC, nil
		}),
	})
	defer call.Leave(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstErr := make(chan error, 1)
	go func() { firstErr <- call.Join(ctx) }()
	<-dialStarted

	// Concurrent second Join must fail immediately without clearing published or dialing again.
	require.ErrorIs(t, call.Join(ctx), ErrInvalid)
	call.mu.Lock()
	require.True(t, call.published, "duplicate Join must not disturb published flag")
	call.mu.Unlock()
	require.Equal(t, int32(1), dialCount.Load())

	close(allowDial)
	srv.acceptJoin(t, 1, nil)
	require.NoError(t, <-firstErr)

	// Calling Join again after already attached also returns ErrInvalid.
	require.ErrorIs(t, call.Join(ctx), ErrInvalid)
}
