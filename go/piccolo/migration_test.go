package piccolo

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/stretchr/testify/require"
)

func TestCrossHostJWTBypassBlockedAfterSourceDrop(t *testing.T) {
	cA, sA := newPipePair()
	cB, sB := newPipePair()
	cEntry, sEntry := newPipePair()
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
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			switch target {
			case "wss://entry.example/signal/v2":
				if entryDials.Add(1) == 1 {
					return cA, nil, nil
				}
				return cEntry, nil, nil
			case "wss://evil-b.example/signal/v2":
				if bDials.Add(1) == 1 {
					return cB, nil, nil
				}
				return nil, nil, closeErr{code: piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED}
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
		return bDials.Load() > 0 || tokCalls.Load() > 1
	}, 150*time.Millisecond, 10*time.Millisecond, "cross-host evil-b must not be dialed without AllowMigrate")
	// Drop source A; reconnect must go straight back to entry.example, never evil-b.
	_ = cA.Close()
	_ = sA.Close()
	reqEntry := readMockReq(t, sEntry)
	require.Equal(t, []byte("r1"), reqEntry.GetAttach().GetResume().GetToken(), "reconnect must go to entry.example")
	sendMockEv(t, sEntry, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("re"), Epoch: 1},
	})
	require.Eventually(t, func() bool {
		return cli.State() == StateAttached
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(0), bDials.Load(), "cross-host evil-b must never be dialed without AllowMigrate")
	require.Equal(t, int32(1), tokCalls.Load(), "only initial entry join should obtain a JWT")
	_ = sB
}

func TestSameSessionSourceReplacedPreservesHandover(t *testing.T) {
	c1, s1 := newPipePair()
	c2, s2 := newPipePair()
	bStarted := make(chan struct{})
	releaseB := make(chan struct{})
	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(context.Context, string) (ReliableConn, *quicmedia.Conn, error) {
			if dials.Add(1) == 1 {
				return c1, nil, nil
			}
			close(bStarted)
			<-releaseB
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
	require.NoError(t, cli.NetworkChanged(context.Background()))
	<-bStarted

	// SFU closes source with REPLACED while candidate attach is still in flight.
	sendMockEv(t, s1, &testSfuEvent{
		Close: &piccolopb.Close{Code: piccolopb.CloseCode_CLOSE_CODE_REPLACED},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.sourceDead && cli.state == StateHandover
	}, time.Second, 5*time.Millisecond)

	close(releaseB)
	_ = readMockReq(t, s2)
	sendMockEv(t, s2, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1},
	})
	require.Eventually(t, func() bool { return cli.State() == StateAttached }, 2*time.Second, 5*time.Millisecond)
}

type allowMigrateLeaveListener struct {
	NopListener
	mu          sync.Mutex
	events      []string
	leaveClient *Client
	leaveOnConn bool
}

func (l *allowMigrateLeaveListener) OnConnectionStateChanged(from, to ClientState) {
	l.mu.Lock()
	l.events = append(l.events, fmt.Sprintf("%s->%s", from, to))
	cli := l.leaveClient
	doLeave := l.leaveOnConn && to == StateConnecting
	l.leaveOnConn = false
	l.mu.Unlock()
	if doLeave && cli != nil {
		_ = cli.Leave(context.Background(), nil)
	}
}

func (l *allowMigrateLeaveListener) OnClosed(piccolopb.CloseCode) {
	l.mu.Lock()
	l.events = append(l.events, "closed")
	l.mu.Unlock()
}

func TestAllowMigrateOutsideLockAndReentrantConnStateLeave(t *testing.T) {
	// 1. AllowMigrate calling cli.State() and cli.Leave() must not deadlock.
	var cli *Client
	c1, s1 := newPipePair()
	policyDone := make(chan struct{})
	cli = NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		AllowMigrate: func(string) bool {
			_ = cli.State()
			_ = cli.Leave(context.Background(), nil)
			close(policyDone)
			return true
		},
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
	sendMockEv(t, s1, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu-b.example/signal/v2", DeadlineMs: 1000},
	})
	select {
	case <-policyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("AllowMigrate deadlocked calling Client.State/Leave")
	}

	// 2. Re-entrant Leave inside OnConnectionStateChanged emits [idle->connecting, connecting->closed, closed].
	lis := &allowMigrateLeaveListener{leaveOnConn: true}
	cli2 := NewClient(ClientConfig{
		URL:      "wss://sfu-a.example/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: lis,
		Connector: funcConnector(func(ctx context.Context, _ string) (ReliableConn, *quicmedia.Conn, error) {
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}),
	})
	lis.mu.Lock()
	lis.leaveClient = cli2
	lis.mu.Unlock()
	require.ErrorIs(t, cli2.Join(context.Background()), ErrClosed)
	require.Eventually(t, func() bool {
		lis.mu.Lock()
		defer lis.mu.Unlock()
		return len(lis.events) == 3
	}, 2*time.Second, 5*time.Millisecond)
	lis.mu.Lock()
	require.Equal(t, []string{"idle->connecting", "connecting->closed", "closed"}, lis.events)
	lis.mu.Unlock()
}

func TestCrossHostJWTProtectedAfterMigrationAndEmptyMigrate(t *testing.T) {
	t.Run("reconnect_after_migration_keeps_cross_host_guard", func(t *testing.T) {
		cA, sA := newPipePair()
		cB, sB := newPipePair()
		cEntry, sEntry := newPipePair()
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
			MaxRetries:       2,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				switch target {
				case "wss://entry.example/signal/v2":
					if entryDials.Add(1) == 1 {
						return cA, nil, nil
					}
					return cEntry, nil, nil
				case "wss://evil-b.example/signal/v2":
					if bDials.Add(1) == 1 {
						return cB, nil, nil
					}
					t.Errorf("must not redial evil-b after UNAUTHORIZED")
					return nil, nil, ErrUnauthorized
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
			return bDials.Load() > 0 || tokCalls.Load() > 1
		}, 150*time.Millisecond, 10*time.Millisecond, "cross-host evil-b must not be dialed without AllowMigrate")
		require.Equal(t, StateAttached, cli.State())
		require.Equal(t, int32(0), bDials.Load())
		require.Equal(t, int32(1), tokCalls.Load())
		_ = sB
		_ = sEntry
	})

	t.Run("empty_migrate_and_resume_tokens_block_fresh_jwt", func(t *testing.T) {
		cA, sA := newPipePair()
		var bDials atomic.Int32
		var tokCalls atomic.Int32

		cli := NewClient(ClientConfig{
			URL: "wss://entry.example/signal/v2",
			Tokens: funcToken(func(context.Context) ([]byte, error) {
				return []byte(fmt.Sprintf("jwt-%d", tokCalls.Add(1))), nil
			}),
			Listener:         NopListener{},
			ReconnectBackoff: 5 * time.Millisecond,
			Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
				if target == "wss://evil-b.example/signal/v2" {
					bDials.Add(1)
					return nil, nil, ErrUnavailable
				}
				return cA, nil, nil
			}),
		})
		defer func() { _ = cli.Leave(context.Background(), nil) }()

		go func() {
			_ = readMockReq(t, sA)
			// Attach with EMPTY resume token.
			sendMockEv(t, sA, &testSfuEvent{
				Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: nil, Epoch: 1},
			})
		}()
		require.NoError(t, cli.Join(context.Background()))

		// Migrate with EMPTY resume token to an unapproved cross-host target.
		sendMockEv(t, sA, &testSfuEvent{
			Migrate: &piccolopb.Migrate{Url: "wss://evil-b.example/signal/v2", DeadlineMs: 500},
		})
		require.Never(t, func() bool {
			return bDials.Load() > 0 || tokCalls.Load() > 1
		}, 150*time.Millisecond, 10*time.Millisecond, "unapproved cross-host target must not be dialed or fetch a fresh JWT")
		require.Equal(t, StateAttached, cli.State())
		require.Equal(t, int32(0), bDials.Load(), "unapproved target must not be dialed with empty tokens")
		require.Equal(t, int32(1), tokCalls.Load(), "unapproved target must not trigger fresh JWT fetch")
	})
}

func TestCrossHostMigrateBlockedByDefaultAndSameHostMultiPortAllowed(t *testing.T) {
	cA, sA := newPipePair()
	cSamePort, sSamePort := newPipePair()
	var evilDials atomic.Int32
	var sameHostDials atomic.Int32

	cli := NewClient(ClientConfig{
		URL:      "wss://SFU.Example.COM:8443/signal/v2",
		Tokens:   staticToken("jwt"),
		Listener: NopListener{},
		Connector: funcConnector(func(_ context.Context, target string) (ReliableConn, *quicmedia.Conn, error) {
			switch target {
			case "wss://SFU.Example.COM:8443/signal/v2":
				return cA, nil, nil
			case "wss://sfu.example.com:9443/signal/v2":
				sameHostDials.Add(1)
				return cSamePort, nil, nil
			case "wss://attacker.example.com:8443/signal/v2":
				evilDials.Add(1)
				return nil, nil, ErrUnavailable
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

	// 1. Cross-host Migrate without AllowMigrate must be ignored before dialing.
	sendMockEv(t, sA, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://attacker.example.com:8443/signal/v2", ResumeToken: []byte("rb"), DeadlineMs: 500},
	})
	require.Never(t, func() bool {
		return evilDials.Load() > 0 || cli.State() == StateHandover
	}, 150*time.Millisecond, 10*time.Millisecond, "cross-host Migrate must be ignored by default")

	// 2. Same-host multi-port Migrate (case-insensitive hostname match) must succeed.
	sendMockEv(t, sA, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://sfu.example.com:9443/signal/v2", ResumeToken: []byte("r2"), DeadlineMs: 2000},
	})
	reqB := readMockReq(t, sSamePort)
	require.Equal(t, []byte("r2"), reqB.GetAttach().GetResume().GetToken())
	sendMockEv(t, sSamePort, &testSfuEvent{
		Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r3"), Epoch: 1},
	})
	require.Eventually(t, func() bool {
		cli.mu.Lock()
		defer cli.mu.Unlock()
		return cli.state == StateAttached && cli.activeURL == "wss://sfu.example.com:9443/signal/v2"
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(0), evilDials.Load())
	require.Equal(t, int32(1), sameHostDials.Load())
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

	// Cross-host migrate without AllowMigrate must be ignored before dialing (no resume-token or JWT exfiltration).
	sendMockEv(t, sA, &testSfuEvent{
		Migrate: &piccolopb.Migrate{Url: "wss://untrusted-b.example/signal/v2", ResumeToken: []byte("rb1"), DeadlineMs: 1000},
	})
	require.Never(t, func() bool {
		return bDials.Load() > 0 || tokCalls.Load() > 1
	}, 150*time.Millisecond, 10*time.Millisecond, "cross-host migrate without AllowMigrate must not dial or mint a fresh JWT")
	require.Equal(t, StateAttached, cli.State())
	_ = sB1
	_ = sB2
}

func TestMaybeRetireDrainingOnRTPNonBlockingAndRaceFreeWithLeave(t *testing.T) {
	cliA, cliAMC, srvA := newTunnelMediaPair(t)
	cliB, cliBMC, srvB := newTunnelMediaPair(t)

	var dials atomic.Int32
	cli := NewClient(ClientConfig{
		URL:             "wss://sfu-a.example/signal/v2",
		Tokens:          staticToken("jwt"),
		Listener:        NopListener{},
		AllowMigrate:    func(string) bool { return true },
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
		require.Never(t, func() bool {
			return bDials.Load() > 0 || tokCalls.Load() > 1
		}, 150*time.Millisecond, 10*time.Millisecond, "cross-host Migrate without AllowMigrate must not dial or mint a fresh JWT")
		require.Equal(t, StateAttached, cli.State())
		_ = sB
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
		require.Never(t, func() bool {
			return bDials.Load() > 0 || tokCalls.Load() > 1
		}, 150*time.Millisecond, 10*time.Millisecond, "cross-host Migrate without AllowMigrate must not dial evil-b")
		_ = cA.Close()
		_ = sA.Close()
		reqEntry := readMockReq(t, sEntry2)
		require.Equal(t, []byte("r1"), reqEntry.GetAttach().GetResume().GetToken())
		sendMockEv(t, sEntry2, &testSfuEvent{
			Attached: &piccolopb.Attached{SessionId: "s1", ResumeToken: []byte("r2"), Epoch: 1},
		})
		require.Eventually(t, func() bool {
			return cli.State() == StateAttached && entryDials.Load() == 2
		}, 2*time.Second, 5*time.Millisecond)
		require.Equal(t, int32(0), bDials.Load(), "untrusted cross-host target must never be dialed without AllowMigrate")
		require.Equal(t, int32(1), tokCalls.Load())
		_ = sB
	})
}
