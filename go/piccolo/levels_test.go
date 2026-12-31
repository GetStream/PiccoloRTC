package piccolo

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/stretchr/testify/require"
)

type mockLevelDecoder struct {
	decodeCalls atomic.Int64
	failNext    atomic.Bool
	mu          sync.Mutex
	removed     []uint32
	sample      float32
}

func (d *mockLevelDecoder) DecodePCM(_ uint32, _ uint8, _ []byte, dst []float32) (int, error) {
	d.decodeCalls.Add(1)
	if d.failNext.Load() {
		return 0, errors.New("decode failed")
	}
	n := min(len(dst), 960)
	for i := range n {
		dst[i] = d.sample
	}
	return n, nil
}

func (d *mockLevelDecoder) RemoveSSRC(ssrc uint32) {
	d.mu.Lock()
	d.removed = append(d.removed, ssrc)
	d.mu.Unlock()
}

func (d *mockLevelDecoder) removedSSRCs() []uint32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]uint32, len(d.removed))
	copy(out, d.removed)
	return out
}

func makeRTPWithExt(pt uint8, seq uint16, ts, ssrc uint32, extID uint8, voice bool, dbov uint8, payload []byte) []byte {
	out := make([]byte, 20+len(payload))
	out[0] = 0x90
	out[1] = pt
	binary.BigEndian.PutUint16(out[2:4], seq)
	binary.BigEndian.PutUint32(out[4:8], ts)
	binary.BigEndian.PutUint32(out[8:12], ssrc)
	binary.BigEndian.PutUint16(out[12:14], 0xBEDE)
	binary.BigEndian.PutUint16(out[14:16], 1)
	v := uint8(0)
	if voice {
		v = 0x80
	}
	out[16] = extID << 4
	out[17] = v | (dbov & 0x7f)
	copy(out[20:], payload)
	return out
}

func makePlainRTP(pt uint8, seq uint16, ts, ssrc uint32, payload []byte) []byte {
	out := make([]byte, 12+len(payload))
	out[0] = 0x80
	out[1] = pt
	binary.BigEndian.PutUint16(out[2:4], seq)
	binary.BigEndian.PutUint32(out[4:8], ts)
	binary.BigEndian.PutUint32(out[8:12], ssrc)
	copy(out[12:], payload)
	return out
}

func TestLevelTrackerDSPParity(t *testing.T) {
	require.InDelta(t, 0.0, rmsToDBov(1.0), 0.01)
	require.InDelta(t, 20.0, rmsToDBov(0.1), 0.05)
	require.InDelta(t, 40.0, rmsToDBov(0.01), 0.05)
	require.Equal(t, float32(127.0), rmsToDBov(float32(math.NaN())))
	require.Equal(t, float32(127.0), rmsToDBov(float32(math.Inf(1))))
	require.Equal(t, float32(127.0), rmsToDBov(-0.5))

	var tr levelTracker
	tr.recordExt(40, false, 10)
	lv, ok := tr.flush(20)
	require.True(t, ok)
	require.False(t, lv.isSpeaking)
	tr.recordExt(40, false, 30)
	lv, ok = tr.flush(20)
	require.True(t, ok)
	require.True(t, lv.isSpeaking)
	require.True(t, lv.fromExtension)

	// Force silence produces one trailing zero then suppresses idle output.
	tr.forceSilence()
	lv, ok = tr.flush(100)
	require.True(t, ok)
	require.Equal(t, float32(0), lv.level)
	require.False(t, lv.isSpeaking)
	_, ok = tr.flush(100)
	require.False(t, ok)
}

func TestCallAudioLevelsExtPrecedenceDecoderFallbackAndLifecycle(t *testing.T) {
	dec := &mockLevelDecoder{sample: 0.4}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels",
		Audio: CallAudioConfig{
			Publish:           false,
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{
			{
				ParticipantId: 1,
				UserId:        "user-local",
				SessionId:     "sess-local",
			},
			{
				ParticipantId: 2,
				UserId:        "user-ext",
				SessionId:     "sess-ext",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   7,
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
					Encodings: []*piccolopb.Encoding{{
						Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
						PayloadType:    111,
						RedPayloadType: 63,
					}},
					Layers: []*piccolopb.Layer{{Ssrc: 0x2222}},
				}}},
			},
			{
				ParticipantId: 3,
				UserId:        "user-pcm",
				SessionId:     "sess-pcm",
				Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
					TrackId:   8,
					TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
					Encodings: []*piccolopb.Encoding{{
						Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
						PayloadType: 111,
					}},
					Layers: []*piccolopb.Layer{{Ssrc: 0x3333}},
				}}},
			},
		},
	})
	call.handleAttached(AttachedInfo{
		SessionID:         "sess-local",
		SelfParticipantID: 1,
	})

	// Deliberately register NO OnAudio subscriber to prove metering still runs.
	var firstCalls atomic.Int64
	call.SetAudioLevelHandler(50*time.Millisecond, func([]AudioLevel) {
		firstCalls.Add(1)
	})
	var mu sync.Mutex
	var latest []AudioLevel
	gotExt := make(chan AudioLevel, 1)
	gotPCM := make(chan AudioLevel, 1)
	gotLocal := make(chan AudioLevel, 1)
	gotZero := make(chan struct{}, 1)
	call.SetAudioLevelHandler(20*time.Millisecond, func(levels []AudioLevel) {
		mu.Lock()
		latest = levels
		mu.Unlock()
		for _, lv := range levels {
			if lv.IsLocal && lv.Level > 0 {
				select {
				case gotLocal <- lv:
				default:
				}
			} else if lv.IsLocal && lv.Level == 0 {
				select {
				case gotZero <- struct{}{}:
				default:
				}
			} else if lv.ParticipantID == 2 && lv.Level > 0 {
				select {
				case gotExt <- lv:
				default:
				}
			} else if lv.ParticipantID == 3 && lv.Level > 0 {
				select {
				case gotPCM <- lv:
				default:
				}
			}
		}
	})

	opus := []byte{0x68, 1, 2, 3, 4}
	// RFC 6464 packet on participant 2 must bypass decoder.
	extPkt := makeRTPWithExt(111, 1, 960, 0x2222, 1, true, 5, opus)
	call.handleRTP(extPkt)
	require.Equal(t, int64(0), dec.decodeCalls.Load(), "decoder must not run when RFC 6464 ext is present")

	// Outer RED packet with RFC 6464 extension on participant 2 must also bypass decoder.
	var redBuf [quicmedia.MaxRTPDatagram]byte
	redPkt, ok := quicmedia.PackREDMultiInto(redBuf[:0], 63, 111, false, 2, 1920, 0x2222, []quicmedia.REDBlock{{TS: 960, Payload: opus}}, opus)
	require.True(t, ok)
	redWithExt := make([]byte, len(redPkt)+8)
	redWithExt[0] = redPkt[0] | 0x10
	copy(redWithExt[1:12], redPkt[1:12])
	binary.BigEndian.PutUint16(redWithExt[12:14], 0xBEDE)
	binary.BigEndian.PutUint16(redWithExt[14:16], 1)
	redWithExt[16] = 1 << 4
	redWithExt[17] = 0x80 | 6
	copy(redWithExt[20:], redPkt[12:])
	call.handleRTP(redWithExt)
	require.Equal(t, int64(0), dec.decodeCalls.Load(), "decoder must not run for RED primary with RFC 6464 ext")

	// Plain RTP packet on participant 3 must invoke AudioLevelDecoder.
	plainPkt := makePlainRTP(111, 1, 960, 0x3333, opus)
	call.handleRTP(plainPkt)
	require.Equal(t, int64(1), dec.decodeCalls.Load())

	// Local PCM observation.
	localPCM := make([]float32, 960)
	for i := range localPCM {
		localPCM[i] = 0.5
	}
	call.ObserveLocalPCM(localPCM)

	// ObservePCM must defer to RFC 6464 while ext is active for participant 2.
	call.ObservePCM(2, 7, make([]float32, 960))

	select {
	case lv := <-gotExt:
		require.True(t, lv.FromExtension)
		require.Equal(t, "user-ext", lv.UserID)
		require.Equal(t, "sess-ext", lv.SessionID)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for RFC 6464 level")
	}
	select {
	case lv := <-gotPCM:
		require.False(t, lv.FromExtension)
		require.Equal(t, "user-pcm", lv.UserID)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for decoder PCM level")
	}
	select {
	case lv := <-gotLocal:
		require.True(t, lv.IsLocal)
		require.Equal(t, uint32(1), lv.ParticipantID)
		require.Equal(t, "sess-local", lv.SessionID)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for local level")
	}
	require.Zero(t, firstCalls.Load(), "replaced handler must never run")

	// Local mute emits trailing zero immediately.
	require.NoError(t, call.Audio.SetMuted(context.Background(), true))
	select {
	case <-gotZero:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for local mute trailing zero")
	}

	// Muting participant 3 notifies decoder RemoveSSRC.
	call.Audio.SetParticipantMuted("sess-pcm", true)
	require.Contains(t, dec.removedSSRCs(), uint32(0x3333))

	// Self-clearing from inside callback must never deadlock.
	doneSelfClear := make(chan struct{})
	call.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {
		call.SetAudioLevelHandler(0, nil)
		select {
		case <-doneSelfClear:
		default:
			close(doneSelfClear)
		}
	})
	call.handleRTP(makeRTPWithExt(111, 3, 2880, 0x2222, 1, true, 10, opus))
	select {
	case <-doneSelfClear:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for self-clear callback")
	}
	mu.Lock()
	_ = latest
	mu.Unlock()
}

func TestCallAudioLevelsBackwardClockDisablesExtHold(t *testing.T) {
	var tr levelTracker
	tr.recordExt(10, true, 5000)
	require.True(t, tr.usingExt(5100))
	require.False(t, tr.usingExt(4999))
}

func TestCallAudioLevelsLeaveConcurrencyNoDeadlock(t *testing.T) {
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example:4433",
		CallCID:       "default:go-levels-leave",
		StatsInterval: -1,
	})
	call.handleAttached(AttachedInfo{
		SessionID:         "sess-local",
		SelfParticipantID: 1,
	})

	entered := make(chan struct{})
	release := make(chan struct{})
	leaveInCB := make(chan error, 1)
	var once sync.Once
	call.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {
		once.Do(func() {
			close(entered)
			<-release
			leaveInCB <- call.Leave(context.Background())
		})
	})

	pcm := make([]float32, 960)
	for i := range pcm {
		pcm[i] = 0.5
	}
	call.ObserveLocalPCM(pcm)

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for audio level callback")
	}

	leaveExt := make(chan error, 1)
	go func() {
		leaveExt <- call.Leave(context.Background())
	}()
	close(release)

	select {
	case <-leaveInCB:
	case <-time.After(2 * time.Second):
		t.Fatal("callback Leave deadlocked")
	}
	select {
	case <-leaveExt:
	case <-time.After(2 * time.Second):
		t.Fatal("external Leave deadlocked")
	}
}

func TestCallAudioLevelsDisableAndSSRCReplacementRemoveSSRCs(t *testing.T) {
	dec := &mockLevelDecoder{sample: 0.3}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-ssrc-replace",
		Audio: CallAudioConfig{
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2,
			UserId:        "user-a",
			SessionId:     "sess-a",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   7,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x1111}},
			}}},
		}},
	})
	call.SetAudioLevelHandler(100*time.Millisecond, func([]AudioLevel) {})

	opus := []byte{0x68, 1, 2, 3}
	call.handleRTP(makePlainRTP(111, 1, 960, 0x1111, opus))

	// Replace SSRC on the same (participantID=2, trackID=7).
	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    2,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 2,
			UserId:        "user-a",
			SessionId:     "sess-a",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   7,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x2222}},
			}}},
		}},
	})
	call.handleRTP(makePlainRTP(111, 2, 1920, 0x2222, opus))
	require.Contains(t, dec.removedSSRCs(), uint32(0x1111))

	// Disabling the handler must release the currently tracked SSRC and clear last flush timestamp.
	call.SetAudioLevelHandler(0, nil)
	require.Contains(t, dec.removedSSRCs(), uint32(0x2222))
	call.levelMu.Lock()
	require.Zero(t, call.levelLastFlushMs)
	call.levelMu.Unlock()
}

func TestCallAudioLevelsColdTrackREDWithOuterExtSkipsDecode(t *testing.T) {
	dec := &mockLevelDecoder{sample: 0.5}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-cold-red",
		Audio: CallAudioConfig{
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 4,
			UserId:        "user-red",
			SessionId:     "sess-red",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   9,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType:    111,
					RedPayloadType: 63,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x4444}},
			}}},
		}},
	})
	got := make(chan AudioLevel, 1)
	call.SetAudioLevelHandler(20*time.Millisecond, func(levels []AudioLevel) {
		for _, lv := range levels {
			if lv.ParticipantID == 4 && lv.Level > 0 {
				select {
				case got <- lv:
				default:
				}
			}
		}
	})

	// 20 ms Opus TOC (0x48 = config 9, 20 ms, mono).
	opus := []byte{0x48, 1, 2, 3, 4}
	var redBuf [quicmedia.MaxRTPDatagram]byte
	redPkt, ok := quicmedia.PackREDMultiInto(redBuf[:0], 63, 111, false, 10, 9600, 0x4444, []quicmedia.REDBlock{{TS: 8640, Payload: opus}}, opus)
	require.True(t, ok)
	redWithExt := make([]byte, len(redPkt)+8)
	redWithExt[0] = redPkt[0] | 0x10
	copy(redWithExt[1:12], redPkt[1:12])
	binary.BigEndian.PutUint16(redWithExt[12:14], 0xBEDE)
	binary.BigEndian.PutUint16(redWithExt[14:16], 1)
	redWithExt[16] = 1 << 4
	redWithExt[17] = 0x80 | 8
	copy(redWithExt[20:], redPkt[12:])

	call.handleRTP(redWithExt)
	require.Equal(t, int64(0), dec.decodeCalls.Load(), "cold-track RED with outer RFC 6464 ext must not invoke decoder for redundant block")
	select {
	case lv := <-got:
		require.True(t, lv.FromExtension)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for cold-track RED extension level")
	}
}

func TestCallAudioLevelsIntervalResetAndConcurrentMuteNonFinitePCM(t *testing.T) {
	require.Equal(t, float32(1.0), computePCMRMS([]float32{float32(math.Inf(1))}))
	require.Equal(t, float32(0.0), computePCMRMS([]float32{float32(math.NaN())}))

	call := NewCall(CallConfig{
		URL:           "wss://sfu.example:4433",
		CallCID:       "default:go-levels-reset-race",
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	var callbacks atomic.Int64
	call.SetAudioLevelHandler(500*time.Millisecond, func([]AudioLevel) {
		callbacks.Add(1)
	})
	// Reset to a short interval and confirm ticks start arriving quickly.
	call.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {
		callbacks.Add(1)
	})

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		samples := [][]float32{
			{0.5, 0.5, 0.5, 0.5},
			{float32(math.Inf(1)), 0.1},
			{float32(math.NaN()), float32(math.NaN())},
		}
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
				call.ObserveLocalPCM(samples[i%len(samples)])
				i++
			}
		}
	}()
	go func() {
		defer wg.Done()
		muted := false
		for {
			select {
			case <-stop:
				return
			default:
				muted = !muted
				_ = call.Audio.SetMuted(context.Background(), muted)
			}
		}
	}()

	require.Eventually(t, func() bool {
		return callbacks.Load() >= 1
	}, time.Second, 5*time.Millisecond, "ticker reset to 20ms must deliver callback promptly")
	close(stop)
	wg.Wait()
}

func TestCallObservePCMMuteConsistencyAndConcurrentParticipantMute(t *testing.T) {
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example:4433",
		CallCID:       "default:go-levels-obs-mute",
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 5,
			UserId:        "user-obs",
			SessionId:     "sess-obs",
		}},
	})

	gotActive := make(chan struct{}, 1)
	gotZero := make(chan struct{}, 1)
	call.SetAudioLevelHandler(20*time.Millisecond, func(levels []AudioLevel) {
		for _, lv := range levels {
			if lv.ParticipantID == 5 {
				if lv.Level > 0 {
					select {
					case gotActive <- struct{}{}:
					default:
					}
				} else {
					select {
					case gotZero <- struct{}{}:
					default:
					}
				}
			}
		}
	})

	pcm := make([]float32, 960)
	for i := range pcm {
		pcm[i] = 0.4
	}
	// While muted, ObservePCM must be ignored.
	call.Audio.SetParticipantMuted("sess-obs", true)
	call.ObservePCM(5, 3, pcm)
	call.levelMu.Lock()
	_, trackedWhileMuted := call.levelMeter.remote[levelKey{participantID: 5, trackID: 3}]
	call.levelMu.Unlock()
	require.False(t, trackedWhileMuted, "ObservePCM must ignore muted participant")

	// Unmute -> ObservePCM records sessionID so muting later removes it and emits trailing zero.
	call.Audio.SetParticipantMuted("sess-obs", false)
	call.ObservePCM(5, 3, pcm)
	select {
	case <-gotActive:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ObservePCM level")
	}
	call.Audio.SetParticipantMuted("sess-obs", true)
	select {
	case <-gotZero:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for trailing zero after muting ObservePCM session")
	}

	// Concurrent mute/unmute calls must leave both mute maps identical.
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 200 {
				call.Audio.SetParticipantMuted("sess-obs", (id+j)%2 == 0)
			}
		}(i)
	}
	wg.Wait()
	call.mu.Lock()
	_, m1 := call.mutedParticipants["sess-obs"]
	call.levelMu.Lock()
	_, m2 := call.levelMutedSessions["sess-obs"]
	call.levelMu.Unlock()
	call.mu.Unlock()
	require.Equal(t, m1, m2, "mutedParticipants and levelMutedSessions must stay synchronized")
}

func TestCallAudioLevelsDecoderFailureCleanup(t *testing.T) {
	dec := &mockLevelDecoder{sample: 0.4}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-dec-fail",
		Audio: CallAudioConfig{
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 6,
			UserId:        "user-dec",
			SessionId:     "sess-dec",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   11,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x6666}},
			}}},
		}},
	})
	call.SetAudioLevelHandler(100*time.Millisecond, func([]AudioLevel) {})

	opus := []byte{0x68, 1, 2, 3}
	// First decode fails -> SSRC is untracked, so RemoveSSRC must be called immediately.
	dec.failNext.Store(true)
	call.handleRTP(makePlainRTP(111, 1, 960, 0x6666, opus))
	require.Equal(t, []uint32{0x6666}, dec.removedSSRCs())

	// Subsequent decode succeeds -> SSRC is now tracked.
	dec.failNext.Store(false)
	call.handleRTP(makePlainRTP(111, 2, 1920, 0x6666, opus))
	require.Equal(t, []uint32{0x6666}, dec.removedSSRCs())

	// Transient decode error on an already-tracked SSRC must not remove it.
	dec.failNext.Store(true)
	call.handleRTP(makePlainRTP(111, 3, 2880, 0x6666, opus))
	require.Equal(t, []uint32{0x6666}, dec.removedSSRCs())
}

func TestCallAudioLevelsRetiringWorkerAndConcurrentDecodeMute(t *testing.T) {
	dec := &mockLevelDecoder{sample: 0.4}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-worker-overlap",
		Audio: CallAudioConfig{
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	call.handleAttached(AttachedInfo{
		SessionID:         "sess-local",
		SelfParticipantID: 1,
	})
	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 8,
			UserId:        "user-race",
			SessionId:     "sess-race",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   12,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x8888}},
			}}},
		}},
	})

	// Retiring worker clears itself, replacement installs immediately, retiring worker calls Leave.
	entered := make(chan struct{})
	release := make(chan struct{})
	leaveDone := make(chan error, 1)
	var replacedCalls atomic.Int64
	var once sync.Once
	call.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {
		once.Do(func() {
			call.SetAudioLevelHandler(0, nil)
			close(entered)
			<-release
			leaveDone <- call.Leave(context.Background())
		})
	})

	pcm := make([]float32, 960)
	for i := range pcm {
		pcm[i] = 0.5
	}
	call.ObserveLocalPCM(pcm)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for retiring worker callback")
	}
	call.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {
		replacedCalls.Add(1)
	})
	close(release)
	select {
	case <-leaveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Leave from retiring worker deadlocked")
	}
	_ = replacedCalls.Load()

	// Concurrent decode + handler disable/re-enable + participant mute toggling under -race.
	c2 := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-dec-race",
		Audio: CallAudioConfig{
			AudioLevelDecoder: &mockLevelDecoder{sample: 0.3},
		},
		StatsInterval: -1,
	})
	defer c2.Leave(context.Background())
	c2.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 9,
			UserId:        "user-r",
			SessionId:     "sess-r",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   13,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x9999}},
			}}},
		}},
	})
	c2.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {})
	opus := []byte{0x68, 1, 2, 3}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 200 {
			c2.handleRTP(makePlainRTP(111, uint16(i+1), uint32(i+1)*960, 0x9999, opus))
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 80 {
			if i%2 == 0 {
				c2.SetAudioLevelHandler(0, nil)
			} else {
				c2.SetAudioLevelHandler(20*time.Millisecond, func([]AudioLevel) {})
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 80 {
			c2.Audio.SetParticipantMuted("sess-r", i%2 == 0)
		}
	}()
	wg.Wait()
}

type blockingLevelDecoder struct {
	calls   atomic.Int64
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	removed []uint32
}

func (d *blockingLevelDecoder) DecodePCM(_ uint32, _ uint8, _ []byte, dst []float32) (int, error) {
	d.calls.Add(1)
	d.once.Do(func() {
		close(d.entered)
		<-d.release
	})
	n := min(len(dst), 960)
	for i := range n {
		dst[i] = 0.4
	}
	return n, nil
}

func (d *blockingLevelDecoder) RemoveSSRC(ssrc uint32) {
	d.mu.Lock()
	d.removed = append(d.removed, ssrc)
	d.mu.Unlock()
}

func (d *blockingLevelDecoder) removedCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.removed)
}

func TestCallAudioLevelsStaleGenDoesNotRemoveReplacementDecoder(t *testing.T) {
	dec := &blockingLevelDecoder{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-stale-gen",
		Audio: CallAudioConfig{
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	const ssrc uint32 = 0x7777
	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 7,
			UserId:        "user-stale",
			SessionId:     "sess-stale",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   14,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: ssrc}},
			}}},
		}},
	})
	call.SetAudioLevelHandler(100*time.Millisecond, func([]AudioLevel) {})

	opus := []byte{0x68, 1, 2, 3}
	pkt1 := makePlainRTP(111, 1, 960, ssrc, opus)
	extPkt := makeRTPWithExt(111, 2, 1920, ssrc, 1, true, 5, opus)

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		call.handleRTP(pkt1)
	}()
	select {
	case <-dec.entered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for pkt1 to enter DecodePCM")
	}

	// Rotate generation while pkt1 (gen 1) is blocked inside DecodePCM.
	call.SetAudioLevelHandler(0, nil)
	call.SetAudioLevelHandler(100*time.Millisecond, func([]AudioLevel) {})

	// Extension path registers ssrc under gen 2 without blocking on levelDecMu.
	call.handleRTP(extPkt)

	close(dec.release)
	<-done1

	require.Equal(t, int64(1), dec.calls.Load())
	require.Equal(t, 0, dec.removedCount(), "stale gen 1 cleanup must not remove active gen 2 SSRC")
	call.levelMu.Lock()
	e := call.levelMeter.remote[levelKey{participantID: 7, trackID: 14}]
	var frames, extFrames uint32
	if e != nil {
		frames = e.tracker.frameCount
		extFrames = e.tracker.extFrames
	}
	call.levelMu.Unlock()
	require.Equal(t, uint32(1), frames)
	require.Equal(t, uint32(1), extFrames)
}

func TestCallAudioLevelsMidDecodeExtensionOverridesPCM(t *testing.T) {
	dec := &blockingLevelDecoder{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	call := NewCall(CallConfig{
		URL:     "wss://sfu.example:4433",
		CallCID: "default:go-levels-mid-decode-ext",
		Audio: CallAudioConfig{
			AudioLevelDecoder: dec,
		},
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	const ssrc uint32 = 0x7778
	call.client.store.Apply(&piccolopb.CallState{
		Epoch:      1,
		Version:    1,
		IsSnapshot: true,
		Participants: []*piccolopb.Participant{{
			ParticipantId: 7,
			UserId:        "user-ext-mid",
			SessionId:     "sess-ext-mid",
			Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
				TrackId:   14,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: ssrc}},
			}}},
		}},
	})
	call.SetAudioLevelHandler(100*time.Millisecond, func([]AudioLevel) {})

	opus := []byte{0x68, 1, 2, 3}
	pkt1 := makePlainRTP(111, 1, 960, ssrc, opus)
	extPkt := makeRTPWithExt(111, 2, 1920, ssrc, 1, true, 5, opus)

	beforeMs := call.nowMs()
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		call.handleRTP(pkt1)
	}()
	select {
	case <-dec.entered:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for pkt1 to enter DecodePCM")
	}

	require.Eventually(t, func() bool {
		return call.nowMs() > beforeMs
	}, 100*time.Millisecond, time.Millisecond)

	// RFC 6464 ext arrives on the same generation while pkt1 is mid-decode.
	call.handleRTP(extPkt)

	close(dec.release)
	<-done1

	require.Equal(t, 0, dec.removedCount(), "active SSRC must stay tracked")
	call.levelMu.Lock()
	e := call.levelMeter.remote[levelKey{participantID: 7, trackID: 14}]
	var frames, extFrames uint32
	if e != nil {
		frames = e.tracker.frameCount
		extFrames = e.tracker.extFrames
	}
	call.levelMu.Unlock()
	require.Equal(t, uint32(1), frames, "mid-decode PCM must not overwrite newer RFC 6464 extension")
	require.Equal(t, uint32(1), extFrames)
}

func TestLevelTrackerClickRejectionNoisyRoomAndDepartedIdentity(t *testing.T) {
	// Single loud frame followed by silence in a 100 ms window must not trigger speaking.
	var click levelTracker
	click.recordExt(10, true, 10)
	for i := uint64(1); i < 5; i++ {
		click.recordExt(127, false, 10+i*20)
	}
	out, ok := click.flush(100)
	require.True(t, ok)
	require.False(t, out.isSpeaking)

	// Steady -50 dBov room noise adapts floor and releases speaking.
	var noisy levelTracker
	noisy.recordExt(25, true, 10)
	noisy.recordExt(25, true, 30)
	out, ok = noisy.flush(100)
	require.True(t, ok)
	require.True(t, out.isSpeaking)
	released := false
	for step := uint64(1); step <= 60; step++ {
		for f := uint64(0); f < 5; f++ {
			noisy.recordExt(50, false, step*100+f*20)
		}
		if o, ok := noisy.flush(100); ok && !o.isSpeaking {
			released = true
			break
		}
	}
	require.True(t, released, "expected adaptive noise floor to release steady -50 dBov noise")

	// Departed participant with two tracks keeps last-known UserID and SessionID on both
	// trailing zeros, even with >512 live participants and late handler enable (nil activeIDs).
	call := NewCall(CallConfig{
		URL:           "wss://sfu.example:4433",
		CallCID:       "default:go-levels-departed",
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	initialParticipants := make([]*piccolopb.Participant, 0, 520)
	initialParticipants = append(initialParticipants, &piccolopb.Participant{
		ParticipantId: 42,
		UserId:        "user-departed",
		SessionId:     "sess-departed",
		Tracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{
			{
				TrackId:   3,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x4242}},
			},
			{
				TrackId:   4,
				TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
				Encodings: []*piccolopb.Encoding{{
					Codec:       piccolopb.CodecId_CODEC_ID_OPUS,
					PayloadType: 111,
				}},
				Layers: []*piccolopb.Layer{{Ssrc: 0x4243}},
			},
		}},
	})
	remainingParticipants := make([]*piccolopb.Participant, 0, 519)
	for i := uint32(100); i < 619; i++ {
		p := &piccolopb.Participant{
			ParticipantId: i,
			UserId:        "user-live",
			SessionId:     "sess-live",
		}
		initialParticipants = append(initialParticipants, p)
		remainingParticipants = append(remainingParticipants, p)
	}
	call.client.store.Apply(&piccolopb.CallState{
		Epoch:        1,
		Version:      1,
		IsSnapshot:   true,
		Participants: initialParticipants,
	})
	call.handleStateChanged(call.client.Snapshot())
	call.levelMu.Lock()
	require.Len(t, call.levelLiveIdentities, 520, "nil activeIDs must not wipe live identities")
	call.levelMu.Unlock()

	gotZeros := make(chan []AudioLevel, 1)
	call.SetAudioLevelHandler(20*time.Millisecond, func(levels []AudioLevel) {
		var zeros []AudioLevel
		for _, lv := range levels {
			if lv.ParticipantID == 42 && lv.Level == 0 {
				zeros = append(zeros, lv)
			}
		}
		if len(zeros) > 0 {
			select {
			case gotZeros <- zeros:
			default:
			}
		}
	})
	call.handleRTP(makeRTPWithExt(111, 1, 960, 0x4242, 1, true, 5, []byte{0x68, 1, 2}))
	call.handleRTP(makeRTPWithExt(111, 2, 1920, 0x4242, 1, true, 5, []byte{0x68, 1, 2}))
	call.handleRTP(makeRTPWithExt(111, 1, 960, 0x4243, 1, true, 5, []byte{0x68, 1, 2}))
	call.handleRTP(makeRTPWithExt(111, 2, 1920, 0x4243, 1, true, 5, []byte{0x68, 1, 2}))
	// Flush once so both trackers are marked emittedActive before removal.
	call.levelMu.Lock()
	stopCh := call.levelStop
	call.levelMu.Unlock()
	call.flushAudioLevels(stopCh)

	// Remove participant 42 while 519 remain live -> triggers retainActive trailing zeros for both tracks.
	call.client.store.Apply(&piccolopb.CallState{
		Epoch:        1,
		Version:      2,
		IsSnapshot:   true,
		Participants: remainingParticipants,
	})
	call.handleStateChanged(call.client.Snapshot())

	select {
	case zeros := <-gotZeros:
		require.Len(t, zeros, 2)
		for _, lv := range zeros {
			require.Equal(t, "user-departed", lv.UserID)
			require.Equal(t, "sess-departed", lv.SessionID)
			require.False(t, lv.IsSpeaking)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for departed participant trailing zeros")
	}
	call.levelMu.Lock()
	_, stillCached := call.levelDepartedIdentities[42]
	call.levelMu.Unlock()
	require.False(t, stillCached, "departed participant identity should be evicted after trailing zeros")
}

func TestHandleStateChangedPopulatesActiveIDsOnLevelActiveTOCTOU(t *testing.T) {
	call := NewCall(CallConfig{
		URL:           "sfu.example:443",
		CallCID:       "default:level-toctou",
		Tokens:        staticToken("jwt"),
		StatsInterval: -1,
	})
	defer call.Leave(context.Background())

	snap := CallSnapshot{
		Epoch:   1,
		Version: 1,
		Participants: []ParticipantView{{
			ParticipantID: 7,
			UserID:        "alice",
			SessionID:     "sess-alice",
		}},
	}
	// Ensure dedup/rxTracks are empty and levelActive is false when handleStateChanged reads c.mu.
	call.levelMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		call.handleStateChanged(snap)
	}()
	// Wait until handleStateChanged has passed c.mu (which leaves activeIDs nil) and blocks on c.levelMu.
	// Since it executes quickly, spin briefly until we acquire nothing extra — better: check deterministic
	// state by enabling levelActive + recording a live tracker while holding levelMu.
	call.levelActive.Store(true)
	call.levelHandler = func([]AudioLevel) {}
	call.levelMeter.recordExt(7, 1, 0x7777, "sess-alice", 5, true, call.nowMs())
	require.True(t, call.levelMeter.hasSSRC(0x7777))
	// Give the goroutine a moment to reach levelMu.Lock() while levelActive was flipped.
	time.Sleep(15 * time.Millisecond)
	call.levelMu.Unlock()
	<-done

	call.levelMu.Lock()
	stillTracked := call.levelMeter.hasSSRC(0x7777)
	call.levelMu.Unlock()
	require.True(t, stillTracked, "handleStateChanged TOCTOU must not pass nil activeIDs and wipe live audio levels")
}
