package piccolo

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/stretchr/testify/require"
)

func TestStagedEpochSnapshotAndPersistRemapAndStateInvariants(t *testing.T) {
	// 1. Nested cap cloning must not retain oversized backing arrays.
	s := NewCallStateStore()
	bigLayers := make([]*piccolopb.Layer, 1000)
	for i := range bigLayers {
		bigLayers[i] = &piccolopb.Layer{Ssrc: uint32(i + 1)}
	}
	res, _, _ := s.ApplyWithDelta(&piccolopb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 1,
			UserId:        "u1",
			Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 1, Layers: bigLayers}}},
			Metadata:      &piccolopb.ParticipantMetadata{Name: "u1", Roles: make([]string, 500)},
		}},
	})
	require.Equal(t, ApplyCommitted, res)
	snap := s.Snapshot()
	require.LessOrEqual(t, cap(snap.Participants[0].Tracks[0].Layers), maxTrackLayers)
	require.LessOrEqual(t, cap(snap.Participants[0].Metadata.Roles), maxMetadataRoles)

	// 2. ForEachParticipant calling Snapshot() on dirty cache must not deadlock.
	s.Apply(&piccolopb.CallState{
		Epoch: 1, Version: 2,
		Participants: []*piccolopb.Participant{{ParticipantId: 1, Backstage: true}},
	})
	forDone := make(chan struct{})
	go func() {
		s.ForEachParticipant(func(ParticipantView) bool {
			_ = s.Snapshot()
			return true
		})
		close(forDone)
	}()
	select {
	case <-forDone:
	case <-time.After(time.Second):
		t.Fatal("ForEachParticipant deadlocked calling Snapshot")
	}

	// 3. Same-commit upsert + remove coalesces against final membership.
	res, _, delta := s.ApplyWithDelta(&piccolopb.CallState{
		Epoch: 1, Version: 3,
		ChunkIndex:   0,
		MoreChunks:   true,
		Participants: []*piccolopb.Participant{{ParticipantId: 2, UserId: "temp"}},
	})
	require.Equal(t, ApplyIncomplete, res)
	res, _, delta = s.ApplyWithDelta(&piccolopb.CallState{
		Epoch: 1, Version: 3,
		ChunkIndex:            1,
		MoreChunks:            false,
		RemovedParticipantIds: []uint32{2},
	})
	require.Equal(t, ApplyCommitted, res)
	require.Empty(t, delta.Participants)

	// 4. Snapshot cache epoch initialized properly (0 -> 7) and PinsChanged set on empty snapshot.
	s2 := NewCallStateStore()
	require.Equal(t, uint32(0), s2.Snapshot().Epoch)
	s2.ApplyAttachedSession(7, "sess", nil)
	require.Equal(t, uint32(7), s2.Snapshot().Epoch)
	res, _, d := s2.ApplyWithDelta(&piccolopb.CallState{
		Epoch: 7, Version: 1, IsSnapshot: true,
		Pins: &piccolopb.PinList{ParticipantIds: []uint32{1}},
	})
	require.Equal(t, ApplyCommitted, res)
	require.True(t, d.PinsChanged)
	res, _, d = s2.ApplyWithDelta(&piccolopb.CallState{
		Epoch: 7, Version: 2, IsSnapshot: true, // omits Pins -> clears pins
	})
	require.Equal(t, ApplyCommitted, res)
	require.True(t, d.PinsChanged)
	require.Empty(t, d.Pins)

	// 5. Full uint32 participant IDs are accepted.
	res, _, _ = s2.ApplyWithDelta(&piccolopb.CallState{
		Epoch: 7, Version: 3, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{ParticipantId: (1 << 24), UserId: "u-wide", SessionId: "s-wide"}},
	})
	require.Equal(t, ApplyCommitted, res)
	require.Len(t, s2.Snapshot().Participants, 1)
	require.Equal(t, uint32(1<<24), s2.Snapshot().Participants[0].ParticipantID)

	// 6. Staged new-epoch snapshot sends remapped Subscribe immediately AND persists remapped ID.
	c1, s1 := newPipePair()
	c2, s2p := newPipePair()
	var idx atomic.Int32
	cli := NewClient(ClientConfig{
		URL:          "wss://sfu-a.example/signal/v2",
		Tokens:       staticToken("jwt"),
		Listener:     NopListener{},
		AllowMigrate: func(string) bool { return true },
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if idx.Add(1) == 1 {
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
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{{ParticipantId: 7, UserId: "bob", SessionId: "sess-bob"}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1, Width: 640},
	}))
	_ = readMockReq(t, s1)

	// Migrate to epoch 2 where Bob is now 42, with the epoch-2 snapshot STAGED before Attached!
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 2000},
	})
	_ = readMockReq(t, s2p)
	sendMockEv(t, s2p, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 42, UserId: "bob", SessionId: "sess-bob"}},
		},
	})
	sendMockEv(t, s2p, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 2},
	})
	remapSub := readMockReq(t, s2p)
	require.Len(t, remapSub.GetSubscribe().GetSubscriptions(), 1)
	require.Equal(t, uint32(42), remapSub.GetSubscribe().GetSubscriptions()[0].ParticipantId)
	cli.mu.Lock()
	require.Len(t, cli.subs, 1)
	require.Equal(t, uint32(42), cli.subs[0].sub.ParticipantId)
	cli.mu.Unlock()
}

func TestEpoch2DisconnectBeforeSnapshotRemapsStagedSnapshot(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	c3, s3 := newPipePair()
	var dials atomic.Int32

	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			switch dials.Add(1) {
			case 1:
				return c1, nil, nil
			case 2:
				return c2, nil, nil
			default:
				return c3, nil, nil
			}
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Attach #1: epoch 1 with Bob = ID 7.
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{
					{ParticipantId: 7, UserId: "bob", SessionId: "sess-bob"},
				},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1, Width: 640},
	}))
	req := readMockReq(t, s1)
	require.Equal(t, uint32(7), req.GetSubscribe().GetSubscriptions()[0].ParticipantId)

	// Attach #2: epoch 2 attaches, then disconnects BEFORE any snapshot arrives.
	_ = c1.Close()
	_ = s1.Close()
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 2},
	})
	require.Eventually(t, func() bool { return cli.store.Epoch() == 2 && dials.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	curEpoch, curVer := cli.store.Cursor()
	require.Equal(t, uint32(0), curEpoch, "Cursor must be unset before first snapshot")
	require.Equal(t, uint32(0), curVer, "Cursor must be unset before first snapshot")

	_ = c2.Close()
	_ = s2.Close()

	// Attach #3: epoch 2 stages snapshot with Bob = ID 42 before Attached.
	att3 := readMockReq(t, s3)
	require.Equal(t, uint32(0), att3.GetAttach().GetResume().GetEpoch(), "Resume must advertise unset cursor before first snapshot")
	sendMockEv(t, s3, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{
				{ParticipantId: 42, UserId: "bob", SessionId: "sess-bob"},
			},
		},
	})
	sendMockEv(t, s3, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r3"), Epoch: 2},
	})

	subReq := readMockReq(t, s3)
	subs := subReq.GetSubscribe().GetSubscriptions()
	require.Len(t, subs, 1)
	require.Equal(t, uint32(42), subs[0].ParticipantId, "staged epoch-2 snapshot must remap ID 7 -> 42")
}

type blockingSnapshotListener struct {
	NopListener
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (l *blockingSnapshotListener) OnStateChanged(snap CallSnapshot) {
	if snap.Epoch == 1 && snap.Version == 2 {
		l.once.Do(func() { close(l.entered) })
		<-l.release
	}
}

func TestRetiringSourceSnapshotDoesNotClearCandidateRemap(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	lis := &blockingSnapshotListener{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}

	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		AllowMigrate:     func(string) bool { return true },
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
				Participants: []*piccolopb.Participant{{ParticipantId: 7, SessionId: "sess-bob"}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 1},
	}))
	_ = readMockReq(t, s1)

	// Source sends a snapshot that blocks inside OnStateChanged.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 2, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 7, SessionId: "sess-bob"}},
		},
	})
	<-lis.entered

	// Ensure blocked callback is always released on test exit so Leave never waits.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(lis.release) }) }
	defer release()

	// While source's callback is blocked, trigger migration to candidate with epoch 2 (no snapshot yet).
	cli.mu.Lock()
	srcLnk := cli.lnk
	cli.mu.Unlock()
	cli.handleMigrate(srcLnk, &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 2000})
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 2},
	})

	// Wait until installLink finishes installing c2 and waits in beginDispatch(c2) for c1's callback.
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.state == StateAttached && cli.subsNeedRemap && cli.activeURL == "wss://sfu-b.example/signal/v2"
	}, 2*time.Second, 5*time.Millisecond)

	// Release source callback; it must NOT clear c2's subsNeedRemap!
	release()
	time.Sleep(30 * time.Millisecond)

	cli.mu.Lock()
	stillNeedsRemap := cli.subsNeedRemap
	cli.mu.Unlock()
	require.True(t, stillNeedsRemap, "retiring source snapshot callback must not clear candidate subsNeedRemap")

	// When c2 delivers epoch-2 snapshot, Bob is remapped to ID 42.
	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 42, SessionId: "sess-bob"}},
		},
	})
	subReq := readMockReq(t, s2)
	subs := subReq.GetSubscribe().GetSubscriptions()
	require.Len(t, subs, 1)
	require.Equal(t, uint32(42), subs[0].ParticipantId)
}

func TestStoreCursorUnsetWhenMissingSnapshotOrResync(t *testing.T) {
	store := NewCallStateStore()
	e, v := store.Cursor()
	require.Equal(t, uint32(0), e)
	require.Equal(t, uint32(0), v)

	store.ApplyAttachedSession(5, "s1", nil)
	e, v = store.Cursor()
	require.Equal(t, uint32(0), e)
	require.Equal(t, uint32(0), v)

	committed, _ := store.Apply(&piccolopb.CallState{Epoch: 5, Version: 3, IsSnapshot: true})
	require.True(t, committed)
	e, v = store.Cursor()
	require.Equal(t, uint32(5), e)
	require.Equal(t, uint32(3), v)

	store.MarkResyncNeeded()
	e, v = store.Cursor()
	require.Equal(t, uint32(0), e)
	require.Equal(t, uint32(0), v)
}

func TestResolveSSRCMediaAndSessionIndex(t *testing.T) {
	store := NewCallStateStore()

	// Early 1-RTT InboundTracks before snapshot allows PT 96 and 111 as Opus/Unspecified.
	store.ApplyInboundTracks(1, &piccolopb.InboundTracks{
		IsSnapshot: true,
		Tracks: []*piccolopb.InboundTrack{{
			ReceiverId:    3,
			ParticipantId: 10,
			TrackId:       1,
			Ssrc:          9001,
		}},
	})
	early, ok := store.ResolveSSRCMedia(9001, 111)
	require.True(t, ok)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED, early.TrackType)
	require.Equal(t, piccolopb.CodecId_CODEC_ID_OPUS, early.Codec)
	_, ok = store.ResolveSSRCMedia(9001, 98)
	require.False(t, ok)

	committed, _ := store.Apply(&piccolopb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{
			{
				ParticipantId: 10,
				UserId:        "alice",
				SessionId:     "sess-alice-1",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{
					{
						TrackId:   1,
						TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
						Encodings: []*piccolopb.Encoding{{
							Codec:          piccolopb.CodecId_CODEC_ID_PCMU,
							PayloadType:    0,
							RedPayloadType: 63,
						}},
						Layers: []*piccolopb.Layer{{Ssrc: 4444}},
					},
					{
						TrackId:   2,
						TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
						Encodings: []*piccolopb.Encoding{{
							Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
							PayloadType: 0, // non-PCMU PT 0 must be rejected
						}},
						Layers: []*piccolopb.Layer{{Ssrc: 4445}},
					},
					{
						TrackId:   3,
						TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO,
						Encodings: []*piccolopb.Encoding{{
							Codec:          piccolopb.CodecId_CODEC_ID_VP8,
							PayloadType:    96,
							RtxPayloadType: 97,
						}},
						Layers: []*piccolopb.Layer{{Ssrc: 5555, RtxSsrc: 5556}},
					},
					{
						TrackId:   4,
						TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
						Layers:    []*piccolopb.Layer{{Ssrc: 6666}},
					},
				}},
			},
		},
	})
	require.True(t, committed)

	// PCMU PT 0 accepted, RED PT 63 accepted, non-PCMU PT 0 rejected.
	r, ok := store.ResolveSSRCMedia(4444, 0)
	require.True(t, ok)
	require.Equal(t, piccolopb.CodecId_CODEC_ID_PCMU, r.Codec)
	require.Equal(t, uint8(0), r.PayloadType)
	rRed, ok := store.ResolveSSRCMedia(4444, 63)
	require.True(t, ok)
	require.True(t, rRed.IsRED)
	_, ok = store.ResolveSSRCMedia(4445, 0)
	require.False(t, ok)

	// Video primary + RTX.
	rVid, ok := store.ResolveSSRCMedia(5555, 96)
	require.True(t, ok)
	require.False(t, rVid.IsRTX)
	rRTX, ok := store.ResolveSSRCMedia(5556, 97)
	require.True(t, ok)
	require.True(t, rRTX.IsRTX)

	// Audio without explicit encodings accepts 96/111, rejects others.
	_, ok = store.ResolveSSRCMedia(6666, 96)
	require.True(t, ok)
	_, ok = store.ResolveSSRCMedia(6666, 111)
	require.True(t, ok)
	_, ok = store.ResolveSSRCMedia(6666, 98)
	require.False(t, ok)

	// Zero heap allocations on ResolveSSRCMedia hot path.
	allocs := testing.AllocsPerRun(1000, func() {
		_, _ = store.ResolveSSRCMedia(4444, 0)
	})
	require.Zero(t, allocs)

	// O(1) session index tracks insert, rename, remove, and epoch change.
	pv, ok := store.ParticipantBySession("sess-alice-1")
	require.True(t, ok)
	require.Equal(t, uint32(10), pv.ParticipantID)

	committed, _ = store.Apply(&piccolopb.CallState{
		Epoch: 1, Version: 2,
		Participants: []*piccolopb.Participant{{ParticipantId: 10, UserId: "alice", SessionId: "sess-alice-2"}},
	})
	require.True(t, committed)
	_, ok = store.ParticipantBySession("sess-alice-1")
	require.False(t, ok)
	pv, ok = store.ParticipantBySession("sess-alice-2")
	require.True(t, ok)
	require.Equal(t, uint32(10), pv.ParticipantID)

	committed, _ = store.Apply(&piccolopb.CallState{
		Epoch: 1, Version: 3,
		RemovedParticipantIds: []uint32{10},
	})
	require.True(t, committed)
	_, ok = store.ParticipantBySession("sess-alice-2")
	require.False(t, ok)

	committed, _ = store.Apply(&piccolopb.CallState{
		Epoch: 2, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{ParticipantId: 20, UserId: "bob", SessionId: "sess-bob"}},
	})
	require.True(t, committed)
	_, ok = store.ParticipantBySession("sess-bob")
	require.True(t, ok)
}

func TestStateStoreChunkAndSessionUpdates(t *testing.T) {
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
		require.Equal(t, uint32(0), s.Snapshot().Version)
		ep, ver = s.Cursor()
		require.Equal(t, uint32(0), ep)
		require.Equal(t, uint32(0), ver)
		_, hasSnap, needsResync := s.stateMeta()
		require.False(t, hasSnap)
		require.False(t, needsResync)
	})
}

func TestResolveSSRCMediaEnforcesRTXFlag(t *testing.T) {
	s := NewCallStateStore()
	s.ApplyAttachedSession(1, "sess-1", &piccolopb.InboundTracks{
		Tracks: []*piccolopb.InboundTrack{
			{ReceiverId: 1, ParticipantId: 2, TrackId: 10, Ssrc: 1001, RtxSsrc: 1002},
		},
	})
	res, _ := s.ApplyWithResult(&piccolopb.CallState{
		Epoch: 1, Version: 1, IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2, UserId: "bob", SessionId: "sb",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId: 10, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    111,
					RtxPayloadType: 97,
					RedPayloadType: 63,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 1001}},
			}}},
		}},
	})
	require.Equal(t, ApplyCommitted, res)
	// Primary SSRC must reject RTX PT; RTX SSRC must reject primary and RED PTs.
	_, ok := s.ResolveSSRCMedia(1001, 97)
	require.False(t, ok)
	_, ok = s.ResolveSSRCMedia(1002, 111)
	require.False(t, ok)
	_, ok = s.ResolveSSRCMedia(1002, 63)
	require.False(t, ok)
	r, ok := s.ResolveSSRCMedia(1002, 97)
	require.True(t, ok)
	require.True(t, r.IsRTX)
	require.False(t, r.IsRED)
}

func TestPartialUpdateAfterRemovalNeedsResync(t *testing.T) {
	s := NewCallStateStore()
	res, _, _ := s.ApplyWithDelta(&piccolopb.CallState{Epoch: 1, Version: 1, IsSnapshot: true, Participants: []*piccolopb.Participant{{ParticipantId: 1, UserId: "alice"}}})
	require.Equal(t, ApplyCommitted, res)
	res, _, _ = s.ApplyWithDelta(&piccolopb.CallState{Epoch: 1, Version: 2, RemovedParticipantIds: []uint32{1}, Participants: []*piccolopb.Participant{{ParticipantId: 1, Backstage: true}}})
	require.Equal(t, ApplyResyncNeeded, res)
	require.Equal(t, uint32(1), s.Version())
}

func TestChunkedDeltaReportsEachRemovalOnce(t *testing.T) {
	store := NewCallStateStore()
	participants := []*piccolopb.Participant{{ParticipantId: 1, UserId: "alice"}}
	res, _, _ := store.ApplyWithDelta(&piccolopb.CallState{Epoch: 1, Version: 1, IsSnapshot: true, Participants: participants})
	require.Equal(t, ApplyCommitted, res)
	res, _, _ = store.ApplyWithDelta(&piccolopb.CallState{Epoch: 1, Version: 2, MoreChunks: true, RemovedParticipantIds: []uint32{1}, Participants: participants})
	require.Equal(t, ApplyIncomplete, res)
	res, _, delta := store.ApplyWithDelta(&piccolopb.CallState{Epoch: 1, Version: 2, ChunkIndex: 1, RemovedParticipantIds: []uint32{1}})
	require.Equal(t, ApplyCommitted, res)
	require.Empty(t, delta.Participants)
	require.Equal(t, []uint32{1}, delta.RemovedIDs)
}
