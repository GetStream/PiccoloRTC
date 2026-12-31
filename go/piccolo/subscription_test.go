package piccolo

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/stretchr/testify/require"
)

type subOnAttachedListener struct {
	NopListener
	cli   *Client
	epoch atomic.Uint32
}

func (l *subOnAttachedListener) OnAttached(info AttachedInfo) {
	if info.Epoch == 2 && l.epoch.CompareAndSwap(0, 2) {
		_ = l.cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
			{ParticipantId: 42, TrackId: 1, Width: 640},
		})
	}
}

func TestSubscribeInOnAttachedNotWipedByEpochSnapshot(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	lis := &subOnAttachedListener{}
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			return c2, nil, nil
		}),
	})
	lis.cli = cli
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	_ = c1.Close()
	_ = s1.Close()
	_ = readMockReq(t, s2)
	// Epoch 2 attaches without snapshot; OnAttached calls Subscribe(42).
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 2},
	})
	subReq := readMockReq(t, s2)
	require.Len(t, subReq.GetSubscribe().GetSubscriptions(), 1)
	require.Equal(t, uint32(42), subReq.GetSubscribe().GetSubscriptions()[0].ParticipantId)

	// Snapshot arrives in epoch 2; Subscribe(42) must NOT be wiped.
	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{ParticipantId: 42, SessionId: "sess-bob"}},
		},
	})
	time.Sleep(50 * time.Millisecond)
	cli.mu.Lock()
	require.Len(t, cli.subs, 1)
	require.Equal(t, uint32(42), cli.subs[0].sub.ParticipantId)
	cli.mu.Unlock()
}

func TestOversizedRemappedSubscribeNotPersistedAndNoReconnect(t *testing.T) {
	c1, s1 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Build 5,600 participants with small IDs (1..5600) in epoch 1 whose Subscribe fits MaxMessageBytes.
	const n = 5600
	p1 := make([]*piccolopb.Participant, n)
	p2 := make([]*piccolopb.Participant, n)
	subs := make([]*piccolopb.TrackSubscription, n)
	remappedSubs := make([]*piccolopb.TrackSubscription, n)
	for i := range n {
		sess := fmt.Sprintf("s%d", i)
		p1[i] = &piccolopb.Participant{ParticipantId: uint32(i + 1), SessionId: sess}
		// Large IDs force 4-byte varints pushing remapped Subscribe over 64 KiB.
		bigID := uint32(3000000 + i)
		p2[i] = &piccolopb.Participant{ParticipantId: bigID, SessionId: sess}
		subs[i] = &piccolopb.TrackSubscription{ParticipantId: uint32(i + 1), TrackId: 1, Width: 128}
		remappedSubs[i] = &piccolopb.TrackSubscription{ParticipantId: bigID, TrackId: 1, Width: 128}
	}
	require.LessOrEqual(t, TypedFrameSize(&piccolopb.Subscribe{Subscriptions: subs}), MaxMessageBytes)
	require.Greater(t, TypedFrameSize(&piccolopb.Subscribe{Subscriptions: remappedSubs}), MaxMessageBytes)

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	// Populate epoch 1 directly in store (bypasses chunk cap for concise test) and seed
	// desired subs directly to exercise the remap MaxMessageBytes guard independently of
	// Subscribe()'s 256-entry API cap.
	committed, _ := cli.store.Apply(&piccolopb.CallState{Epoch: 1, Version: 1, IsSnapshot: true, Participants: p1})
	require.True(t, committed)
	desired := make([]desiredSub, n)
	for i := range n {
		desired[i] = desiredSub{sessionID: fmt.Sprintf("s%d", i), sub: subs[i]}
	}
	cli.mu.Lock()
	cli.subs = desired
	cli.subsEpoch = 1
	cli.subsSet = true
	cli.subsRev = 1
	cli.mu.Unlock()

	// Move to epoch 2 where remapped IDs push Subscribe over MaxMessageBytes.
	committed, epochChanged := cli.store.Apply(&piccolopb.CallState{Epoch: 2, Version: 1, IsSnapshot: true, Participants: p2})
	require.True(t, committed && epochChanged)
	cli.reconcileDesired(context.Background(), cli.lnk, ^uint64(0), true)

	// Must NOT persist oversized remapped subs and must NOT retire/reconnect the link.
	cli.mu.Lock()
	gotEpoch := cli.subsEpoch
	gotFirstID := cli.subs[0].sub.ParticipantId
	gotState := cli.state
	cli.mu.Unlock()
	require.Equal(t, uint32(1), gotEpoch, "oversized remapped subs must not be persisted")
	require.Equal(t, uint32(1), gotFirstID)
	require.Equal(t, StateAttached, gotState)
	require.Equal(t, int32(1), dials.Load())
}

type captureAttachedListener struct {
	NopListener
	ch chan AttachedInfo
}

func (l *captureAttachedListener) OnAttached(info AttachedInfo) {
	l.ch <- info
}

func TestUnresolvedSessionIntentAndDeltaRebind(t *testing.T) {
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		AllowMigrate:     func(string) bool { return true },
		ReconnectBackoff: 5 * time.Millisecond,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	// Pre-join session-only intent must defer wire send and populate Attach.subscribe.
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{SessionId: "sess-bob", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO, Rid: "h"},
	}))

	go func() {
		att := readMockReq(t, s1).GetAttach()
		require.NotNil(t, att)
		require.Len(t, att.GetSubscribe().GetSubscriptions(), 1)
		sub := att.GetSubscribe().GetSubscriptions()[0]
		require.Equal(t, uint32(0), sub.ParticipantId)
		require.Equal(t, "sess-bob", sub.SessionId)
		require.Equal(t, piccolopb.TrackType_TRACK_TYPE_VIDEO, sub.TrackType)

		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		// Snapshot without Bob preserves intent and sends 0 empty Subscribe frames.
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{Epoch: 1, Version: 1, IsSnapshot: true},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)

	noCtx, noCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer noCancel()
	raw, err := s1.ReadFrame(noCtx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "empty snapshot must not emit empty Subscribe, got %x", raw)

	// Delta introducing Bob resolves (10, 2) and transmits compact wire Subscribe.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 2,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 10,
				UserId:        "bob",
				SessionId:     "sess-bob",
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 2, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	subReq := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq.GetSubscriptions(), 1)
	require.Equal(t, uint32(10), subReq.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(2), subReq.GetSubscriptions()[0].TrackId)
	require.Empty(t, subReq.GetSubscriptions()[0].SessionId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED, subReq.GetSubscriptions()[0].TrackType)

	// Metadata-only delta must NOT emit a duplicate Subscribe.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 3,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 10,
				Metadata:      &piccolopb.ParticipantMetadata{Name: "Bob Updated"},
			}},
		},
	})
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 3 }, time.Second, 5*time.Millisecond)
	dupCtx, dupCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer dupCancel()
	raw, err = s1.ReadFrame(dupCtx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "unchanged metadata delta must not resend Subscribe, got %x", raw)

	// Same-epoch track replacement (track 2 -> track 5) auto-rebinds and sends (10, 5).
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 4,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 10,
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 5, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	subReq2 := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq2.GetSubscriptions(), 1)
	require.Equal(t, uint32(10), subReq2.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(5), subReq2.GetSubscriptions()[0].TrackId)

	// Bind (10, 5) in InboundTracks so clearing Bob's TrackList emits an empty Subscribe.
	sendMockEv(t, s1, &testSfuEvent{
		SessionUpdate: &piccolopb.SessionUpdate{
			InboundTracks: &piccolopb.InboundTracks{
				IsSnapshot: true,
				Tracks: []*piccolopb.InboundTrack{{
					ReceiverId:    1,
					ParticipantId: 10,
					TrackId:       5,
					Ssrc:          5001,
				}},
			},
		},
	})
	require.Eventually(t, func() bool { return cli.store.HasInboundTrack(10, 5) }, time.Second, 5*time.Millisecond)

	// Explicit empty TrackList parks track_id=0 while preserving session_id intent.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 5,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 10,
				Tracks:        &piccolopb.TrackList{},
			}},
		},
	})
	subReqEmpty := readMockReq(t, s1).GetSubscribe()
	require.NotNil(t, subReqEmpty)
	require.Empty(t, subReqEmpty.GetSubscriptions())

	// Republishing track 8 rebinds and sends (10, 8).
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 6,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 10,
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 8, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	subReq3 := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq3.GetSubscriptions(), 1)
	require.Equal(t, uint32(10), subReq3.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(8), subReq3.GetSubscriptions()[0].TrackId)
}

func TestPIDTrackTypeImmediateAndNumericOriginEpoch(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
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

	// Pre-join numeric-only intent must NOT emit Attach.subscribe on cold Join and must NOT resurrect.
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 9, TrackId: 2},
	}))

	go func() {
		att := readMockReq(t, s1).GetAttach()
		require.Nil(t, att.GetSubscribe(), "pre-join numeric-only intent must omit Attach.subscribe on cold Join")
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r1"), Epoch: 1},
		})
		sendMockEv(t, s1, &testSfuEvent{
			CallState: &piccolopb.CallState{
				Epoch: 1, Version: 1, IsSnapshot: true,
				Participants: []*piccolopb.Participant{
					{
						ParticipantId: 7,
						UserId:        "no-sess",
						SessionId:     "",
						Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 14, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
					},
					{ParticipantId: 9, UserId: "other", SessionId: "sess-other"},
				},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	// Wait for epoch-1 snapshot and consume the replayed pre-join Subscribe(9, 2).
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)
	_ = readMockReq(t, s1)

	// (pid=7, track_id=0, track_type=VIDEO) resolves immediately to (7, 14).
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{ParticipantId: 7, TrackId: 0, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
	}))
	subReq := readMockReq(t, s1).GetSubscribe()
	require.Len(t, subReq.GetSubscriptions(), 1)
	require.Equal(t, uint32(7), subReq.GetSubscriptions()[0].ParticipantId)
	require.Equal(t, uint32(14), subReq.GetSubscriptions()[0].TrackId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED, subReq.GetSubscriptions()[0].TrackType)

	// Verify buildAttachSubscribeLocked omits numeric-only intent for cold (0) and mismatched epochs.
	cli.mu.Lock()
	attCold, _ := cli.buildAttachSubscribeLocked(0)
	attEp2, _ := cli.buildAttachSubscribeLocked(2)
	attEp1, _ := cli.buildAttachSubscribeLocked(1)
	cli.mu.Unlock()
	require.Nil(t, attCold, "numeric-only intent must not be sent on cold Attach")
	require.Nil(t, attEp2, "numeric-only intent must not be sent on mismatched epoch Attach")
	require.NotNil(t, attEp1, "numeric-only intent is valid on matching resume epoch")

	// Migrate to epoch 2: numeric-only intent from originEpoch=1 must NOT resurrect even if pid 7 exists.
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 1000},
	})
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 2, Version: 1, IsSnapshot: true,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 7,
				UserId:        "stranger",
				SessionId:     "sess-stranger",
				Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 14, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2b"), Epoch: 2},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.activeURL == "wss://sfu-b.example/signal/v2" && cli.subsEpoch == 2 && len(cli.subs) == 0
	}, time.Second, 5*time.Millisecond)
}

func TestDuplicateSubscribeSuppressed(t *testing.T) {
	c1, s1 := newPipePair()
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		AllowMigrate:     func(string) bool { return true },
		ReconnectBackoff: 5 * time.Millisecond,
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
				Participants: []*piccolopb.Participant{{
					ParticipantId: 10,
					SessionId:     "sess-bob",
					Tracks:        &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 2, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
				}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{SessionId: "sess-bob", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
	}))
	_ = readMockReq(t, s1)

	// Calling reconcileDesired with identical resolved subs must send nothing.
	cli.reconcileDesired(context.Background(), cli.lnk, ^uint64(0), true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	raw, err := s1.ReadFrame(ctx, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded, "duplicate Subscribe must be suppressed, got %x", raw)
}

func TestAttachedInfoSessionUpdateResumeTokenAndGetters(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	c3, s3 := newPipePair()
	var dials atomic.Int32
	var sfuBDials atomic.Int32
	lis := &captureAttachedListener{ch: make(chan AttachedInfo, 4)}
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu-a.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		AllowMigrate:     func(string) bool { return true },
		ReconnectBackoff: 5 * time.Second,
		MaxBackoff:       10 * time.Second,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			if target == "wss://sfu-b.example/signal/v2" {
				if sfuBDials.Add(1) == 1 {
					return c2, nil, nil
				}
				return nil, nil, ErrUnavailable
			}
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			return c3, nil, nil
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	require.Equal(t, uint32(0), cli.Generation())
	require.False(t, cli.MediaCapable())
	require.Equal(t, 0, cli.MaxDatagramSize())

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{
				SessionId:     "self",
				ResumeToken:   []byte("att-tok"),
				Epoch:         1,
				SessionUpdate: &piccolopb.SessionUpdate{ResumeToken: []byte("dir-tok")},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	info := <-lis.ch
	require.Equal(t, "wss://sfu-a.example/signal/v2", info.URL)
	require.False(t, info.MediaCapable)
	require.Equal(t, uint32(1), info.Generation)
	require.Equal(t, uint32(1), cli.Generation())
	require.False(t, cli.MediaCapable())
	require.Equal(t, 0, cli.MaxDatagramSize())

	// Failed handover attempt must NOT bump committed Generation().
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("m-tok"), DeadlineMs: 400},
	})
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &testSfuEvent{
		Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_UNAVAILABLE},
	})
	_ = s2.Close()
	require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, uint32(1), cli.Generation(), "failed handover must not bump committed Generation()")

	// Drop s1 so client enters Reconnecting with 5s backoff; NetworkChanged must wake it immediately
	// and send the rotated SessionUpdate.ResumeToken ("dir-tok").
	_ = s1.Close()
	_ = c1.Close()
	require.Eventually(t, func() bool { return cli.State() == StateReconnecting }, time.Second, 5*time.Millisecond)

	start := time.Now()
	require.NoError(t, cli.NetworkChanged(context.Background()))
	att3 := readMockReq(t, s3).GetAttach()
	require.Less(t, time.Since(start), time.Second, "NetworkChanged must wake reconnect backoff immediately")
	require.Equal(t, []byte("dir-tok"), att3.GetResume().GetToken(), "embedded SessionUpdate.ResumeToken must rotate resume token")
	sendMockEv(t, s3, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r3"), Epoch: 1},
	})
	info3 := <-lis.ch
	require.Equal(t, info3.Generation, cli.Generation())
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
		c2, s2 := newPipePair()
		var dials atomic.Int32
		cli := NewClient(ClientConfig{
			URL:      "wss://entry.example/signal/v2",
			Tokens:   staticToken("jwt"),
			Listener: NopListener{},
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
		// Alice is sent immediately.
		req1 := readMockReq(t, s1)
		subs1 := req1.GetSubscribe().GetSubscriptions()
		require.Len(t, subs1, 1)
		require.Equal(t, uint32(10), subs1[0].ParticipantId)

		// Same-epoch reconnect with no new snapshot must still send Alice's resolved sub.
		cli.mu.Lock()
		cli.attachedAt = time.Now().Add(-time.Minute)
		cli.mu.Unlock()
		reconnSubCh := make(chan []*piccolopb.TrackSubscription, 1)
		go func() {
			_ = readMockReq(t, s2)
			// Server accepts resume on same epoch without InboundTracks so client reconciles via Subscribe.
			sendMockEv(t, s2, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "self", ResumeToken: []byte("r2"), Epoch: 1},
			})
			reconnSubCh <- readMockReq(t, s2).GetSubscribe().GetSubscriptions()
		}()
		_ = c1.Close()
		var subsReconn []*piccolopb.TrackSubscription
		select {
		case subsReconn = <-reconnSubCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Subscribe on resumed link")
		}
		require.Len(t, subsReconn, 1, "same-epoch reconnect must re-send resolved subset even with unresolved entry")
		require.Equal(t, uint32(10), subsReconn[0].ParticipantId)
		require.Equal(t, uint32(1), subsReconn[0].TrackId)

		// When Bob joins in a delta on the resumed link, both Alice and Bob are sent.
		sendMockEv(t, s2, &testSfuEvent{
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
		req2 := readMockReq(t, s2)
		subs2 := req2.GetSubscribe().GetSubscriptions()
		require.Len(t, subs2, 2)
		require.Equal(t, uint32(10), subs2[0].ParticipantId)
		require.Equal(t, uint32(20), subs2[1].ParticipantId)
	})
}

func TestResolveTrackOnParticipantAndSameEpochRemap(t *testing.T) {
	// Missing track list with explicit desiredTrackType must not keep stale trackID.
	tid, tt := resolveTrackOnParticipant(ParticipantView{
		ParticipantID: 10,
		SessionID:     "sb",
		hasTrackList:  false,
	}, 42, piccolopb.TrackType_TRACK_TYPE_VIDEO)
	require.Equal(t, uint32(0), tid)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_VIDEO, tt)

	// Unspecified track type keeps desiredTrackID when track list is absent.
	tid, tt = resolveTrackOnParticipant(ParticipantView{
		ParticipantID: 10,
		SessionID:     "sb",
		hasTrackList:  false,
	}, 42, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED)
	require.Equal(t, uint32(42), tid)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED, tt)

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
				Participants: []*piccolopb.Participant{{
					ParticipantId: 10, UserId: "bob", SessionId: "sb",
					Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 2, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
				}},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{SessionId: "sb", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
	}))
	sub1 := readMockReq(t, s1).GetSubscribe().GetSubscriptions()
	require.Len(t, sub1, 1)
	require.Equal(t, uint32(10), sub1[0].ParticipantId)
	require.Equal(t, uint32(2), sub1[0].TrackId)

	// Rejoin under a new participant_id (30) with same session_id "sb" -> must rebind to (30, 9).
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 2,
			RemovedParticipantIds: []uint32{10},
			Participants: []*piccolopb.Participant{{
				ParticipantId: 30, UserId: "bob", SessionId: "sb",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 9, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	sub2 := readMockReq(t, s1).GetSubscribe().GetSubscriptions()
	require.Len(t, sub2, 1)
	require.Equal(t, uint32(30), sub2[0].ParticipantId)
	require.Equal(t, uint32(9), sub2[0].TrackId)

	// Remove participant 30 -> !ok clears participant_id and track_id.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 3,
			RemovedParticipantIds: []uint32{30},
		},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return len(cli.subs) == 1 && cli.subs[0].sub.ParticipantId == 0 && cli.subs[0].sub.TrackId == 0
	}, 2*time.Second, 5*time.Millisecond)

	// Re-add participant 40 with tracks and rebind.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 4,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 40, UserId: "bob", SessionId: "sb",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 12, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
			}},
		},
	})
	sub3 := readMockReq(t, s1).GetSubscribe().GetSubscriptions()
	require.Len(t, sub3, 1)
	require.Equal(t, uint32(40), sub3[0].ParticipantId)
	require.Equal(t, uint32(12), sub3[0].TrackId)

	// Replace participant 40 record WITHOUT Tracks field (hasTrackList == false, len(Tracks) == 0)
	// -> !fullRemap must park TrackId = 0.
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 5,
			Participants: []*piccolopb.Participant{{
				ParticipantId: 40, UserId: "bob", SessionId: "sb",
			}},
		},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return len(cli.subs) == 1 && cli.subs[0].sub.ParticipantId == 40 && cli.subs[0].sub.TrackId == 0
	}, 2*time.Second, 5*time.Millisecond)
}

func TestSessionlessNumericSubscriptionResolvesOnLaterDelta(t *testing.T) {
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
					{
						ParticipantId: 7, UserId: "no-sess", SessionId: "",
					},
				},
			},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	require.Eventually(t, func() bool { return cli.Snapshot().Version == 1 }, 2*time.Second, 5*time.Millisecond)

	// Mix an already-resolved subscription (so deferSend=false and subsNeedRemap=false)
	// with a sessionless numeric intent whose VIDEO track arrives in a later same-epoch delta.
	require.NoError(t, cli.Subscribe(context.Background(), []*piccolopb.TrackSubscription{
		{SessionId: "sa", TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
		{ParticipantId: 7, TrackId: 0, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO},
	}))
	sub1 := readMockReq(t, s1).GetSubscribe().GetSubscriptions()
	require.Len(t, sub1, 1)
	require.Equal(t, uint32(10), sub1[0].ParticipantId)
	require.Equal(t, uint32(1), sub1[0].TrackId)

	// Later same-epoch delta publishes pid 7's VIDEO track (SessionId stays empty).
	sendMockEv(t, s1, &testSfuEvent{
		CallState: &piccolopb.CallState{
			Epoch: 1, Version: 2,
			Participants: []*piccolopb.Participant{
				{
					ParticipantId: 7, UserId: "no-sess", SessionId: "",
					Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{TrackId: 14, TrackType: piccolopb.TrackType_TRACK_TYPE_VIDEO}}},
				},
			},
		},
	})
	sub2 := readMockReq(t, s1).GetSubscribe().GetSubscriptions()
	require.Len(t, sub2, 2)
	require.Equal(t, uint32(10), sub2[0].ParticipantId)
	require.Equal(t, uint32(1), sub2[0].TrackId)
	require.Equal(t, uint32(7), sub2[1].ParticipantId)
	require.Equal(t, uint32(14), sub2[1].TrackId)
	require.Equal(t, piccolopb.TrackType_TRACK_TYPE_UNSPECIFIED, sub2[1].TrackType)
}
