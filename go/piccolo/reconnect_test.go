package piccolo

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/stretchr/testify/require"
)

func TestMaxRetriesErrClosedFinishesClose(t *testing.T) {
	cli := NewClient(ClientConfig{
		URL:        "wss://sfu-a.example/signal/v2",
		Tokens:     staticToken("jwt"),
		Listener:   NopListener{},
		MaxRetries: 1,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return nil, nil, ErrClosed
		}),
	})
	err := cli.Join(context.Background())
	require.Error(t, err)
	require.Equal(t, StateClosed, cli.State())
}

func TestLeaveInsideStateConnectingPreventsAttach(t *testing.T) {
	cA, sA := newPipePair()
	var dials atomic.Int32
	lis := &allowMigrateLeaveListener{leaveOnConn: true}
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			return cA, nil, nil
		}),
	})
	lis.leaveClient = cli

	err := cli.Join(context.Background())
	require.ErrorIs(t, err, ErrClosed)
	require.Equal(t, int32(0), dials.Load(), "must not dial or send Attach after Leave inside StateConnecting")
	_ = sA.Close()
	lis.mu.Lock()
	require.Equal(t, []string{"idle->connecting", "connecting->closed", "closed"}, lis.events)
	lis.mu.Unlock()
}

func TestDeniedRefreshRoutesToEntryWithoutWastingRetry(t *testing.T) {
	cA, sA := newPipePair()
	cB, sB := newPipePair()
	cEntry, sEntry := newPipePair()
	var entryDials atomic.Int32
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
				return cEntry, nil, nil
			case "wss://evil-b.example/signal/v2":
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
	require.Never(t, func() bool {
		return cli.State() == StateHandover
	}, 150*time.Millisecond, 10*time.Millisecond, "cross-host evil-b without AllowMigrate must be ignored before dialing")
	_ = cA.Close()
	_ = sA.Close()
	reqEntry := readMockReq(t, sEntry)
	require.Equal(t, []byte("r1"), reqEntry.GetAttach().GetResume().GetToken())
	sendMockEv(t, sEntry, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("re"), Epoch: 1},
	})
	require.Eventually(t, func() bool {
		return cli.State() == StateAttached && entryDials.Load() == 2
	}, 2*time.Second, 5*time.Millisecond)
	_ = sB
}

func TestResumeExpiredAfterSourceLossStillColdJoins(t *testing.T) {
	cA, sA := newPipePair()
	cB1, sB1 := newPipePair()
	cB2, sB2 := newPipePair()
	var bDials atomic.Int32
	var tokCalls atomic.Int32

	cli := NewClient(ClientConfig{
		URL: "wss://entry.example/signal/v2",
		AllowMigrate: func(target string) bool {
			return target == "wss://sfu-b.example/signal/v2"
		},
		Tokens: funcToken(func(context.Context) ([]byte, error) {
			return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
		}),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		MaxRetries:       2,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			switch target {
			case "wss://entry.example/signal/v2":
				return cA, nil, nil
			case "wss://sfu-b.example/signal/v2":
				switch bDials.Add(1) {
				case 1:
					return cB1, nil, nil
				case 2:
					return nil, nil, ErrUnavailable
				default:
					return cB2, nil, nil
				}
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
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: uint32(initialMigrateBackoff / 2 / time.Millisecond)},
	})
	_ = readMockReq(t, sB1)
	_ = cA.Close()
	_ = sA.Close()
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.sourceDead
	}, time.Second, 5*time.Millisecond)

	// Return RESUME_EXPIRED from sfu-b AND immediately fail the first cold Join dial with
	// a transient error so runMigrate exits to attachWithRetry with refreshCode=RESUME_EXPIRED.
	sendMockEv(t, sB1, &testSfuEvent{
		Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
	})
	reqB2 := readMockReq(t, sB2)
	require.NotEmpty(t, reqB2.GetAttach().GetJoin().GetToken(), "RESUME_EXPIRED must cold-join on an approved target")
	sendMockEv(t, sB2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s2", ResumeToken: []byte("rb2"), Epoch: 1},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.state == StateAttached && cli.activeURL == "wss://sfu-b.example/signal/v2"
	}, 2*time.Second, 5*time.Millisecond)
}

func TestAtomicReplacedClosesWhenNoActiveHandover(t *testing.T) {
	c1, s1 := newPipePair()
	lis := &recListener{}
	cli := NewClient(ClientConfig{
		URL:      "wss://entry.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			return c1, nil, nil
		}),
	})
	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))

	// Calling reconnect with CLOSE_CODE_REPLACED when no handover is active must close terminally.
	cli.reconnect(cli.lnk, piccolopb.CloseCode_CLOSE_CODE_REPLACED)
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return lis.closed
	}, 2*time.Second, 5*time.Millisecond)
	lis.mu.Lock()
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_REPLACED, lis.closedCode)
	lis.mu.Unlock()
	require.Equal(t, StateClosed, cli.State())
}

func TestCallFullTerminalOnInitialJoin(t *testing.T) {
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://sfu.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		MaxRetries:       5,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			c, s := newPipePair()
			go func() {
				_ = readMockReq(t, s)
				sendMockEv(t, s, &testSfuEvent{
					Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_CALL_FULL},
				})
			}()
			return c, nil, nil
		}),
	})
	err := cli.Join(context.Background())
	require.Error(t, err)
	code, _ := closeCodeAndAction(err)
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_CALL_FULL, code)
	require.Equal(t, int32(1), dials.Load(), "CALL_FULL on initial Join must not retry")
	require.Equal(t, StateClosed, cli.State())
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

func TestParseConnectorTargetRejectsControlChars(t *testing.T) {
	for _, bad := range []string{
		"wss://sfu.example\x00/signal/v2",
		"wss://sfu.example\r\n/signal/v2",
		"wss://sfu.example/signal v2",
		"sfu.example:443\x7f",
		"sfu.example\x01:443",
	} {
		_, _, _, _, err := parseConnectorTarget(bad, "/signal/v2")
		require.ErrorIs(t, err, ErrInvalid, "expected rejection for %q", bad)
	}
}

func TestAttachWithRetryStopsOnFreshUnauthorized(t *testing.T) {
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		MaxRetries:       0,
		Connector: funcConnector(func(_ context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			dials.Add(1)
			c, s := newPipePair()
			go func() {
				defer func() { _ = s.Close() }()
				_ = readMockReq(t, s)
				sendMockEv(t, s, &testSfuEvent{
					Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
				})
			}()
			return c, nil, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := cli.attachWithRetry(ctx, "wss://entry.example/signal/v2", nil, true, 0, true, true, 0)
	var ce closeErr
	require.ErrorAs(t, err, &ce)
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED, ce.code)
	require.Equal(t, int32(1), dials.Load())
}

func TestAttachWithRetryRedirectsOnceToEntryOnFreshUnauthorized(t *testing.T) {
	var targetDials atomic.Int32
	var entryDials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         NopListener{},
		ReconnectBackoff: 5 * time.Millisecond,
		MaxBackoff:       10 * time.Millisecond,
		MaxRetries:       0,
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			c, s := newPipePair()
			if target == "wss://sfu-b.example/signal/v2" {
				targetDials.Add(1)
				go func() {
					defer func() { _ = s.Close() }()
					_ = readMockReq(t, s)
					sendMockEv(t, s, &testSfuEvent{
						Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
					})
				}()
			} else {
				entryDials.Add(1)
				go func() {
					defer func() { _ = s.Close() }()
					_ = readMockReq(t, s)
					sendMockEv(t, s, &testSfuEvent{
						Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED},
					})
				}()
			}
			return c, nil, nil
		}),
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := cli.attachWithRetry(ctx, "wss://sfu-b.example/signal/v2", nil, true, 0, true, true, 0)
	var ce closeErr
	require.ErrorAs(t, err, &ce)
	require.Equal(t, piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED, ce.code)
	require.Equal(t, int32(1), targetDials.Load())
	require.Equal(t, int32(1), entryDials.Load())
}

func TestWithWriteDeadlineCancelsBlockedWrite(t *testing.T) {
	// Pre-canceled context returns entered=false without touching deadline or fn.
	canceledCtx, cancelEarly := context.WithCancel(context.Background())
	cancelEarly()
	var fnCalled, dlCalled bool
	entered, err := withWriteDeadline(canceledCtx, func(time.Time) error {
		dlCalled = true
		return nil
	}, func() error {
		fnCalled = true
		return nil
	})
	require.False(t, entered)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, dlCalled)
	require.False(t, fnCalled)

	// Mid-write cancellation returns entered=true and context.Canceled.
	ctx, cancel := context.WithCancel(context.Background())
	expired := make(chan struct{})
	started := make(chan struct{})
	type res struct {
		entered bool
		err     error
	}
	done := make(chan res, 1)

	go func() {
		en, wErr := withWriteDeadline(ctx, func(dl time.Time) error {
			if dl.Equal(time.Unix(1, 0)) {
				close(expired)
			}
			return nil
		}, func() error {
			close(started)
			<-expired
			return context.DeadlineExceeded
		})
		done <- res{entered: en, err: wErr}
	}()

	<-started
	cancel()
	select {
	case r := <-done:
		require.True(t, r.entered)
		require.ErrorIs(t, r.err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("withWriteDeadline did not unblock on context cancel")
	}
}

type recordingConnListener struct {
	NopListener
	mu          sync.Mutex
	transitions []stateTransition
}

func (l *recordingConnListener) OnConnectionStateChanged(from, to ClientState) {
	l.mu.Lock()
	l.transitions = append(l.transitions, stateTransition{from: from, to: to})
	l.mu.Unlock()
}

func (l *recordingConnListener) hasTransition(from, to ClientState) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, tr := range l.transitions {
		if tr.from == from && tr.to == to {
			return true
		}
	}
	return false
}

func TestReconnectTransitionsBackToReconnectingAndNetworkChangedWakesConnecting(t *testing.T) {
	lis := &recordingConnListener{}
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	c3, s3 := newPipePair()
	var dials atomic.Int32
	attempt4At := make(chan struct{}, 1)
	cli := NewClient(ClientConfig{
		URL:              "wss://entry.example/signal/v2",
		Tokens:           staticToken("jwt"),
		Listener:         lis,
		ReconnectBackoff: 2 * time.Second,
		MaxBackoff:       5 * time.Second,
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			switch dials.Add(1) {
			case 1:
				return c1, nil, nil
			case 2:
				return c2, nil, nil
			case 3:
				return nil, nil, errors.New("transient dial failure")
			default:
				select {
				case attempt4At <- struct{}{}:
				default:
				}
				return c3, nil, nil
			}
		}),
	})
	defer func() { _ = cli.Leave(context.Background(), nil) }()

	go func() {
		_ = readMockReq(t, s1)
		sendMockEv(t, s1, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s-1", ResumeToken: []byte("r1"), Epoch: 1},
		})
	}()
	require.NoError(t, cli.Join(context.Background()))
	// Mark connection stable so reconnect fires dial 2 immediately, then sleeps
	// on ReconnectBackoff (2s) only after dial 3 fails.
	cli.mu.Lock()
	cli.attachedAt = time.Now().Add(-time.Minute)
	cli.mu.Unlock()

	// Serve RESUME_EXPIRED on dial 2 so attachWithRetry enters StateConnecting for fresh join.
	go func() {
		_ = readMockReq(t, s2)
		sendMockEv(t, s2, &testSfuEvent{
			Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED},
		})
	}()
	go func() {
		_ = readMockReq(t, s3)
		sendMockEv(t, s3, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s-2", ResumeToken: []byte("r2"), Epoch: 2},
		})
	}()

	// Trigger reconnect from a dropped link.
	_ = c1.Close()

	// Wait until the client has transitioned back Connecting -> Reconnecting on backoff.
	require.Eventually(t, func() bool {
		return lis.hasTransition(StateConnecting, StateReconnecting) && cli.State() == StateReconnecting
	}, 2*time.Second, 5*time.Millisecond, "non-initial reconnect failure must transition StateConnecting -> StateReconnecting")

	// Verify NetworkChanged wakes reconnectWake even when state == StateConnecting.
	cli.mu.Lock()
	cli.transitionLocked(StateConnecting)
	cli.mu.Unlock()
	require.NoError(t, cli.NetworkChanged(context.Background()))
	select {
	case <-attempt4At:
	case <-time.After(1 * time.Second):
		t.Fatal("NetworkChanged in StateConnecting did not wake reconnect backoff")
	}
	require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
}
