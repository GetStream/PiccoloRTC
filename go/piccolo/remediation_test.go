package piccolo

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/gobwas/ws"
	"github.com/pion/rtcp"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

func TestStateStoreRemediationParityCases(t *testing.T) {
	t.Run("non_snapshot_delta_chunk0_while_pending_requests_resync", func(t *testing.T) {
		s := NewCallStateStore()
		res, _ := s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sa"}},
		})
		require.Equal(t, ApplyCommitted, res)

		// Start multi-chunk delta v2.
		res, _ = s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 2, ChunkIndex: 0, MoreChunks: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 1, Backstage: true}},
		})
		require.Equal(t, ApplyIncomplete, res)

		// Interleaved non-snapshot delta chunk 0 (v3) while pending must request resync.
		res, _ = s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 3, ChunkIndex: 0, MoreChunks: false,
			Participants: []*piccolopb.Participant{{ParticipantId: 1, Backstage: false}},
		})
		require.Equal(t, ApplyResyncNeeded, res)
		require.Equal(t, uint32(1), s.Version())
		ep, ver := s.Cursor()
		require.Equal(t, uint32(0), ep)
		require.Equal(t, uint32(0), ver)

		// Subsequent delta stays blocked until a fresh snapshot commits.
		res, _ = s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 4,
			Participants: []*piccolopb.Participant{{ParticipantId: 1, Backstage: true}},
		})
		require.Equal(t, ApplyResyncNeeded, res)
	})

	t.Run("patch_only_delta_unknown_participant_requests_resync", func(t *testing.T) {
		s := NewCallStateStore()
		res, _ := s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sa"}},
		})
		require.Equal(t, ApplyCommitted, res)

		// Patch-only delta (UserId == "") for unknown ParticipantId 99 must not fabricate a ghost.
		res, _ = s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 2,
			Participants: []*piccolopb.Participant{
				{ParticipantId: 1, Backstage: true},
				{ParticipantId: 99, Backstage: true},
			},
		})
		require.Equal(t, ApplyResyncNeeded, res)
		_, ok := s.Participant(99)
		require.False(t, ok)
		require.Equal(t, uint32(1), s.Version())
		// Atomicity: participant 1 update from the rejected delta must not have committed.
		alice, ok := s.Participant(1)
		require.True(t, ok)
		require.False(t, alice.Backstage)
	})

	t.Run("apply_attached_session_resets_cursor_on_same_epoch_session_change", func(t *testing.T) {
		s := NewCallStateStore()
		s.ApplyAttachedSession(1, "sess-1", nil)
		res, _ := s.ApplyWithResult(&piccolopb.CallState{
			Epoch: 1, Version: 5, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 1, UserId: "alice", SessionId: "sa"}},
		})
		require.Equal(t, ApplyCommitted, res)
		ep, ver := s.Cursor()
		require.Equal(t, uint32(1), ep)
		require.Equal(t, uint32(5), ver)

		// Same-epoch session change resets ver, hasSnapshot, and needsResync.
		s.MarkResyncNeeded()
		s.ApplyAttachedSession(1, "sess-2", nil)
		require.Equal(t, uint32(0), s.Version())
		ep, ver = s.Cursor()
		require.Equal(t, uint32(0), ep)
		require.Equal(t, uint32(0), ver)
		_, hasSnap, needsResync := s.stateMeta()
		require.False(t, hasSnap)
		require.False(t, needsResync)
	})
}

func TestClientReconnectsOnCallStateResyncAndStagedOverflow(t *testing.T) {
	t.Run("resync_needed_in_readloop_triggers_reconnect", func(t *testing.T) {
		c1, s1 := newPipePair()
		c2, s2 := newPipePair()
		var dials atomic.Int32
		cli := NewClient(ClientConfig{
			URL:              "wss://entry.example/signal/v2",
			Tokens:           staticToken("jwt"),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
				if dials.Add(1) == 1 {
					return c1, nil, nil
				}
				return c2, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, s1)
			sendMockEv(t, s1, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))

		// Send a delta without any snapshot -> ApplyResyncNeeded -> reconnect with cursor (0,0).
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{Epoch: 1, Version: 1},
		})
		req2 := readMockReq(t, s2)
		require.NotNil(t, req2.GetAttach().GetResume())
		require.Equal(t, uint32(0), req2.GetAttach().GetResume().GetEpoch())
		require.Equal(t, uint32(0), req2.GetAttach().GetResume().GetStateVersion())
		sendMockEv(t, s2, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1},
		})
		require.Eventually(t, func() bool {
			return dials.Load() == 2 && cli.State() == StateAttached
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("staged_overflow_in_install_link_triggers_reconnect", func(t *testing.T) {
		c1, s1 := newPipePair()
		c2, s2 := newPipePair()
		var dials atomic.Int32
		cli := NewClient(ClientConfig{
			URL:              "wss://entry.example/signal/v2",
			Tokens:           staticToken("jwt"),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
				if dials.Add(1) == 1 {
					return c1, nil, nil
				}
				return c2, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, s1)
			// Stage > maxPendingChunks CallState frames before Attached to force stagedOverflow.
			for i := range maxPendingChunks + 1 {
				sendMockEv(t, s1, &testSfuEvent{
					CallState: &piccolopb.CallState{
						Epoch: 1, Version: uint32(i + 1), IsSnapshot: true,
					},
				})
			}
			sendMockEv(t, s1, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))

		req2 := readMockReq(t, s2)
		require.NotNil(t, req2.GetAttach().GetResume())
		require.Equal(t, uint32(0), req2.GetAttach().GetResume().GetEpoch())
		sendMockEv(t, s2, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1},
		})
		require.Eventually(t, func() bool {
			return dials.Load() == 2 && cli.State() == StateAttached
		}, 2*time.Second, 5*time.Millisecond)
	})
}

func TestHandoverChainedMigrationJWTAnchorAndUserinfoRejected(t *testing.T) {
	require.False(t, isValidMigrateURL("wss://entry.example/signal/v2", "wss://user:pass@evil.example/signal/v2"))
	require.False(t, isValidMigrateURL("ws://entry.example/signal/v2", "ws://user@evil.example/signal/v2"))
	_, _, _, _, err := parseConnectorTarget("wss://user:pass@entry.example/signal/v2", "/signal/v2")
	require.ErrorIs(t, err, ErrInvalid)

	// Chained migration: trusted entry -> untrusted sfu-b -> untrusted sfu-b (matches activeURL, NOT c.cfg.URL).
	cA, sA := newPipePair()
	cB1, sB1 := newPipePair()
	cB2, sB2 := newPipePair()
	var tokCalls atomic.Int32
	var bDials atomic.Int32

	cli := NewClient(ClientConfig{
		URL: "wss://entry.example/signal/v2",
		Tokens: funcToken(func(context.Context) ([]byte, error) {
			return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
		}),
		Listener: NopListener{},
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			switch target {
			case "wss://entry.example/signal/v2":
				return cA, nil, nil
			case "wss://untrusted-b.example/signal/v2":
				if bDials.Add(1) == 1 {
					return cB1, nil, nil
				}
				return cB2, nil, nil
			default:
				return nil, nil, ErrUnavailable
			}
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	go func() {
		_ = readMockReq(t, sA)
		sendMockEv(t, sA, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Equal(t, int32(1), tokCalls.Load())

	// Migrate trusted entry -> untrusted-b.
	sendMockEv(t, sA, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://untrusted-b.example/signal/v2", ResumeToken: []byte("rb1"), DeadlineMs: 1000},
	})
	reqB1 := readMockReq(t, sB1)
	require.NotNil(t, reqB1.GetAttach().GetResume())
	sendMockEv(t, sB1, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("rb2"), Epoch: 1},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.activeURL == "wss://untrusted-b.example/signal/v2" && cli.state == StateAttached
	}, 2*time.Second, 5*time.Millisecond)

	// Chained migrate untrusted-b -> untrusted-b that replies UNAUTHORIZED:
	// MUST NOT mint a fresh JWT because anchor is c.cfg.URL (entry.example), not activeURL.
	sendMockEv(t, sB1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://untrusted-b.example/signal/v2", ResumeToken: []byte("rb3"), DeadlineMs: 500},
	})
	reqB2 := readMockReq(t, sB2)
	require.NotNil(t, reqB2.GetAttach().GetResume())
	sendMockEv(t, sB2, &testSfuEvent{
		Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.state == StateAttached && cli.migCancel == nil
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), tokCalls.Load(), "chained migration to untrusted host must not mint a fresh JWT")
}

func TestSubscribeCrossEpochDeferralAndPartialUnresolved(t *testing.T) {
	t.Run("cross_epoch_gap_defers_stale_participant_id", func(t *testing.T) {
		c1, s1 := newPipePair()
		c2, s2 := newPipePair()
		var dials atomic.Int32
		cli := NewClient(ClientConfig{
			URL:              "wss://entry.example/signal/v2",
			Tokens:           staticToken("jwt"),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
				if dials.Add(1) == 1 {
					return c1, nil, nil
				}
				return c2, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, s1)
			sendMockEv(t, s1, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
			})
			sendMockEv(t, s1, &testSfuEvent{
				CallState: &piccolopb.CallState{
					Epoch: 1, Version: 1, IsSnapshot: true,
					Participants: []*piccolopb.Participant{{ParticipantId: 7, UserId: "alice", SessionId: "sa"}},
				},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))
		require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

		require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
			{ParticipantId: 7, TrackId: 1},
		}))
		_ = readMockReq(t, s1)

		// Reconnect into epoch 2 BEFORE any epoch-2 snapshot arrives.
		_ = c1.Close()
		_ = s1.Close()
		_ = readMockReq(t, s2)
		sendMockEv(t, s2, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 2},
		})
		require.Eventually(t, func() bool { return cli.store.Epoch() == 2 && cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)

		// Calling Subscribe with stale epoch-1 ParticipantId during cross-epoch gap must defer send.
		require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
			{ParticipantId: 7, TrackId: 1},
		}))
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err := s2.ReadFrame(ctx, nil)
		require.Error(t, err, "must not send stale epoch-1 participant_id during cross-epoch gap")
		cli.mu.Lock()
		require.True(t, cli.subsNeedRemap)
		cli.mu.Unlock()
	})

	t.Run("partial_unresolved_sends_resolved_subset_immediately", func(t *testing.T) {
		c1, s1 := newPipePair()
		cli := NewClient(ClientConfig{
			URL:      "wss://entry.example/signal/v2",
			Tokens:   staticToken("jwt"),
			Listener: NopListener{},
			Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
				return c1, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, s1)
			sendMockEv(t, s1, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
			})
			sendMockEv(t, s1, &testSfuEvent{
				CallState: &piccolopb.CallState{
					Epoch: 1, Version: 1, IsSnapshot: true,
					Participants: []*piccolopb.Participant{
						{
							ParticipantId: 10, UserId: "alice", SessionId: "sa",
							Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
						},
					},
				},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))
		require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

		require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
			{SessionId: "sa", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
			{SessionId: "sb", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
		}))
		// Alice is sent immediately while subsNeedRemap stays true for Bob.
		req1 := readMockReq(t, s1)
		subs1 := req1.GetSubscribe().GetSubscriptions()
		require.Len(t, subs1, 1)
		require.Equal(t, uint32(10), subs1[0].ParticipantId)
		cli.mu.Lock()
		require.True(t, cli.subsNeedRemap)
		cli.mu.Unlock()

		// When Bob joins in a delta, both Alice and Bob are sent.
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 2,
				Participants: []*piccolopb.Participant{
					{
						ParticipantId: 20, UserId: "bob", SessionId: "sb",
						Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 2, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
					},
				},
			},
		})
		req2 := readMockReq(t, s1)
		subs2 := req2.GetSubscribe().GetSubscriptions()
		require.Len(t, subs2, 2)
		require.Equal(t, uint32(10), subs2[0].ParticipantId)
		require.Equal(t, uint32(20), subs2[1].ParticipantId)
	})
}

func remediationQUICPair(t *testing.T) (*quic.Conn, *quic.Conn) {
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
	srvQC, cliQC := remediationQUICPair(t)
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
	cliFC := NewQUICStreamConn(cliStream, cliMC.EphemeralSender(), func() error { return nil })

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
		srvFC := NewQUICStreamConn(srvStream, srvMC.EphemeralSender(), func() error { return nil })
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
	call.handleRTP(makeAudioRTP(remoteSSRC, 9, 9*960, false, []byte{9}))
	red11, ok := quicmedia.PackREDMultiIntoCap(buf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 11, 11*960, remoteSSRC, []quicmedia.REDBlock{
		{TS: 9 * 960, Payload: []byte{9}},
		{TS: 10 * 960, Payload: []byte{10}},
	}, []byte{11}, quicmedia.MaxRTPDatagram)
	require.True(t, ok)
	call.handleRTP(red11)
	require.Equal(t, uint64(0), call.Stats().DuplicatesDropped)

	// Lossless RED packet 12 [10, 11, 12] -> zero duplicatesDropped increment for recovered blocks.
	red12, ok := quicmedia.PackREDMultiIntoCap(buf[:0], quicmedia.REDPayloadType, quicmedia.DefaultPayloadType, false, 12, 12*960, remoteSSRC, []quicmedia.REDBlock{
		{TS: 10 * 960, Payload: []byte{10}},
		{TS: 11 * 960, Payload: []byte{11}},
	}, []byte{12}, quicmedia.MaxRTPDatagram)
	require.True(t, ok)
	call.handleRTP(red12)
	require.Equal(t, uint64(0), call.Stats().DuplicatesDropped)

	// Wait briefly to confirm no NACK was sent on RTCP.
	time.Sleep(50 * time.Millisecond)
	rtcpMu.Lock()
	require.Empty(t, nacks)
	rtcpMu.Unlock()

	// Remote mute clears RED history.
	require.True(t, call.Audio.WriteOpus([]byte{0x01, 0x02}, 960))
	require.True(t, call.Audio.WriteOpus([]byte{0x03, 0x04}, 960))
	call.mu.Lock()
	require.True(t, call.txHasPrev1)
	require.True(t, call.txHasPrev2)
	call.mu.Unlock()
	sendEv(t, srvFC, &testSfuEvent{
		SessionUpdate: &piccolopb.SessionUpdate{
			RemoteMutes: []*piccolopb.RemoteMute{{TrackId: call.audio.TrackID}},
		},
	})
	require.Eventually(t, func() bool { return call.Audio.Muted() }, 2*time.Second, 5*time.Millisecond)
	call.mu.Lock()
	require.False(t, call.txHasPrev1)
	require.False(t, call.txHasPrev2)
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
	require.False(t, call.txHasPrev1)
	require.False(t, call.txHasPrev2)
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
	srvQC, cliQC := remediationQUICPair(t)
	srvStreamCh := make(chan *quic.Stream, 1)
	go func() {
		st, err := srvQC.AcceptStream(context.Background())
		if err == nil {
			srvStreamCh <- st
		}
	}()
	cliStream, err := cliQC.OpenStreamSync(context.Background())
	require.NoError(t, err)

	cliFC := NewQUICStreamConn(cliStream, nil, nil)
	payload := append([]byte{FrameClientClose}, bytes.Repeat([]byte{0x08}, 4)...)
	require.NoError(t, cliFC.WriteFrame(context.Background(), payload))
	require.NoError(t, cliFC.Close())

	srvStream := <-srvStreamCh
	srvFC := NewQUICStreamConn(srvStream, nil, nil)
	gotFrame, err := srvFC.ReadFrame(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, payload, gotFrame)
	_ = srvFC.Close()
}

func TestMaybeRetireDrainingOnRTPNonBlockingAndRaceFreeWithLeave(t *testing.T) {
	cliA, cliAMC, srvA := newTunnelMediaPair(t)
	cliB, cliBMC, srvB := newTunnelMediaPair(t)

	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:             "wss://sfu-a.example/signal/v2",
		Tokens:          staticToken("jwt"),
		Listener:        NopListener{},
		HandoverOverlap: 500 * time.Millisecond,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return cliA, cliAMC, nil
			}
			return cliB, cliBMC, nil
		}),
	})

	go func() {
		_ = readAttach(t, srvA)
		sendEv(t, srvA.fc, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	sendEv(t, srvA.fc, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	})
	_ = readAttach(t, srvB)
	sendEv(t, srvB.fc, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r3"), Epoch: 1},
	})
	require.Eventually(t, func() bool { return cli.drainingActive.Load() }, 2*time.Second, 5*time.Millisecond)

	// Wait past minHandoverOverlapGrace and race maybeRetireDrainingOnRTP with Leave().
	time.Sleep(minHandoverOverlapGrace + 10*time.Millisecond)
	cli.mu.Lock()
	active := cli.lnk
	cli.mu.Unlock()
	var retireElapsed atomic.Int64
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		start := time.Now()
		cli.maybeRetireDrainingOnRTP(active)
		retireElapsed.Store(time.Since(start).Nanoseconds())
	}()
	go func() {
		defer wg.Done()
		_ = cli.Leave(context.Background(), nil)
	}()
	wg.Wait()
	require.Less(t, time.Duration(retireElapsed.Load()), 150*time.Millisecond, "maybeRetireDrainingOnRTP must not block on retireLink")
	done := make(chan struct{})
	go func() {
		cli.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("background goroutines leaked after Leave()")
	}
}

func TestCrossHostResumeExpiredWithoutAllowMigrateNeverSendsJWT(t *testing.T) {
	t.Run("source_alive_rolls_back", func(t *testing.T) {
		cA, sA := newPipePair()
		cB, sB := newPipePair()
		var tokCalls atomic.Int32
		var bDials atomic.Int32

		cli := NewClient(ClientConfig{
			URL: "wss://entry.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
			}),
			Listener: NopListener{},
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				switch target {
				case "wss://entry.example/signal/v2":
					return cA, nil, nil
				case "wss://evil-b.example/signal/v2":
					bDials.Add(1)
					return cB, nil, nil
				default:
					return nil, nil, ErrUnavailable
				}
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))
		require.Equal(t, int32(1), tokCalls.Load())

		sendMockEv(t, sA, &testSfuEvent{
			Migrate: &piccolopb.Migrate{Url: "wss://evil-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 1000},
		})
		reqB := readMockReq(t, sB)
		require.NotNil(t, reqB.GetAttach().GetResume())
		sendMockEv(t, sB, &testSfuEvent{
			Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
		})

		require.Eventually(t, func() bool {
			cli.mu.Lock()
			defer cli.mu.Unlock()
			return cli.state == StateAttached && cli.migCancel == nil
		}, 2*time.Second, 5*time.Millisecond)
		require.Equal(t, int32(1), tokCalls.Load(), "RESUME_EXPIRED on untrusted target must not mint a fresh JWT")
		require.Equal(t, int32(1), bDials.Load())
	})

	t.Run("source_dead_redirects_to_entry", func(t *testing.T) {
		cA, sA := newPipePair()
		cB, sB := newPipePair()
		cEntry2, sEntry2 := newPipePair()
		var entryDials atomic.Int32
		var bDials atomic.Int32
		var tokCalls atomic.Int32

		cli := NewClient(ClientConfig{
			URL: "wss://entry.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
			}),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			MaxBackoff:       10 * time.Millisecond,
			MaxRetries:       1,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				switch target {
				case "wss://entry.example/signal/v2":
					if entryDials.Add(1) == 1 {
						return cA, nil, nil
					}
					return cEntry2, nil, nil
				case "wss://evil-b.example/signal/v2":
					bDials.Add(1)
					return cB, nil, nil
				default:
					return nil, nil, ErrUnavailable
				}
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, sA)
			sendMockEv(t, sA, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))

		sendMockEv(t, sA, &testSfuEvent{
			Migrate: &piccolopb.Migrate{Url: "wss://evil-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 1000},
		})
		_ = readMockReq(t, sB)
		_ = cA.Close()
		_ = sA.Close()
		require.Eventually(t, func() bool {
			cli.mu.Lock()
			defer cli.mu.Unlock()
			return cli.sourceDead
		}, time.Second, 5*time.Millisecond)

		sendMockEv(t, sB, &testSfuEvent{
			Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
		})
		reqEntry := readMockReq(t, sEntry2)
		require.Equal(t, []byte("jwt-2"), reqEntry.GetAttach().GetJoin().GetToken())
		sendMockEv(t, sEntry2, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s2", ResumeToken: []byte("r2"), Epoch: 1},
		})
		require.Eventually(t, func() bool {
			return cli.State() == StateAttached && entryDials.Load() == 2
		}, 2*time.Second, 5*time.Millisecond)
		require.Equal(t, int32(1), bDials.Load(), "fresh JWT must never be sent to untrusted target after RESUME_EXPIRED")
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
