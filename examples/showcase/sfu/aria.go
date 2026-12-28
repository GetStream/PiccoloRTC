package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/thesyncim/gopus"
)

const (
	ariaAudioSSRC    uint32 = 0xA121A001
	ariaAudioTrackID uint32 = 1
)

type hintedConnector struct {
	tlsCfg *tls.Config
	mu     sync.Mutex
	prefer piccolo.TransportMode
}

func (c *hintedConnector) SetPreferred(t string) {
	c.mu.Lock()
	switch t {
	case "quic":
		c.prefer = piccolo.TransportQUIC
	case "tcp":
		c.prefer = piccolo.TransportTCP
	case "wss":
		c.prefer = piccolo.TransportWSS
	default:
		c.prefer = piccolo.TransportAuto
	}
	c.mu.Unlock()
}

func (c *hintedConnector) Connect(ctx context.Context, target string) (piccolo.ReliableConn, *quicmedia.Conn, error) {
	c.mu.Lock()
	mode := c.prefer
	c.mu.Unlock()
	if strings.HasPrefix(strings.ToLower(target), "wss://") {
		mode = piccolo.TransportWSS
	}
	return (piccolo.DefaultConnector{TLS: c.tlsCfg, WSPath: wsSignalPath, Transport: mode}).Connect(ctx, target)
}

// AriaPeer is a Go SDK participant streaming live Opus audio, QST1 stats, and auto-replies.
type AriaPeer struct {
	call      *piccolo.Call
	chimeLeft atomic.Int32
	replyCh   chan any
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	once      sync.Once
}

func StartAriaPeer(ctx context.Context, entryURL, callCID string, ca *devCA, hub *Hub) (*AriaPeer, error) {
	tok, err := piccolo.JSONToken(map[string]any{"user_id": "aria", "name": "Aria (Go SDK)", "roles": []string{"host"}})
	if err != nil {
		return nil, fmt.Errorf("aria token: %w", err)
	}
	conn := &hintedConnector{tlsCfg: ca.ClientTLSConfig("localhost")}
	aCtx, cancel := context.WithCancel(context.Background())
	call := piccolo.NewCall(piccolo.CallConfig{
		URL:              entryURL,
		CallCID:          callCID,
		UnifiedSessionID: "aria-go-sdk",
		ClientDetails: &piccolopb.ClientDetails{
			Sdk:        "piccolo-go",
			SdkVersion: "showcase",
			Os:         "go",
			Device:     "aria-peer",
		},
		Codecs:          []piccolopb.CodecId{piccolopb.CodecId_CODEC_ID_OPUS},
		IncludeMetadata: true,
		Connector:       conn,
		Tokens:          tok,
		AllowMigrate:    func(string) bool { return true },
		Audio: piccolo.CallAudioConfig{
			Publish:     true,
			TrackID:     ariaAudioTrackID,
			SSRC:        ariaAudioSSRC,
			PayloadType: quicmedia.DefaultPayloadType,
			ClockRate:   audioSampleRate,
			Channels:    audioChannels,
		},
		StatsInterval: 2 * time.Second,
	})
	peer := &AriaPeer{
		call:    call,
		replyCh: make(chan any, 8),
		ctx:     aCtx,
		cancel:  cancel,
	}

	call.OnEvent("chat.message", func(data []byte) {
		var msg struct{ Text string }
		_ = json.Unmarshal(data, &msg)
		reply := "Loud and clear from Aria!"
		if t := strings.TrimSpace(msg.Text); t != "" {
			reply = fmt.Sprintf("Aria heard: %q", t)
		}
		peer.chimeLeft.Store(15)
		select {
		case peer.replyCh <- map[string]any{"text": reply, "reply_to": msg.Text, "from": "aria"}:
		default:
		}
	})
	call.OnEvent("reaction.burst", func(data []byte) {
		var react struct{ Emoji string }
		_ = json.Unmarshal(data, &react)
		if react.Emoji == "" {
			react.Emoji = "✨"
		}
		peer.chimeLeft.Store(10)
		call.SendUnreliable("aria.reaction", map[string]any{"emoji": react.Emoji, "from": "aria"})
	})
	if err := call.Join(ctx); err != nil {
		cancel()
		return nil, fmt.Errorf("aria join: %w", err)
	}
	st := call.State()
	slog.Info("aria attached", "session", st.SessionID, "url", entryURL, "gen", st.Generation)
	if hub != nil {
		hub.SetMigrateHint(func(sid, transport string) {
			if sid == peer.SessionID() {
				conn.SetPreferred(transport)
			}
		})
	}
	peer.wg.Add(2)
	go peer.audioLoop()
	go peer.replyLoop()
	return peer, nil
}

func (a *AriaPeer) SessionID() string { return a.call.State().SessionID }

func (a *AriaPeer) Close() {
	a.once.Do(func() {
		a.cancel()
		a.wg.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = a.call.Leave(ctx)
		cancel()
	})
}

func (a *AriaPeer) replyLoop() {
	defer a.wg.Done()
	for {
		select {
		case <-a.ctx.Done():
			return
		case payload := <-a.replyCh:
			ctx, cancel := context.WithTimeout(a.ctx, 2*time.Second)
			_ = a.call.Send(ctx, "aria.reply", payload)
			cancel()
		}
	}
}

func (a *AriaPeer) audioLoop() {
	defer a.wg.Done()
	enc, err := gopus.NewEncoder(gopus.EncoderConfig{SampleRate: audioSampleRate, Channels: audioChannels, Application: gopus.ApplicationAudio})
	if err != nil {
		slog.Error("aria gopus encoder init failed", "err", err)
		return
	}
	const baseBitrate = uint32(32000)
	appliedBitrate := baseBitrate
	_ = enc.SetBitrate(int(appliedBitrate))
	pcm, opusBuf := make([]float32, audioFrameSamples), make([]byte, 512)
	silence := []byte{0xf8, 0xff, 0xfe}
	chords := [5]float64{261.63, 329.63, 392.00, 493.88, 587.33}
	var phases [5]float64
	var lfo, chime float64
	step := func(p *float64, f float64) float64 {
		s := math.Sin(*p)
		if *p += 2 * math.Pi * f / audioSampleRate; *p >= 2*math.Pi {
			*p -= 2 * math.Pi
		}
		return s
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
			if a.call.Audio.Muted() {
				a.call.Audio.WriteOpus(silence, audioFrameSamples)
				continue
			}
			if target := a.call.Audio.OpusBitrate(baseBitrate); target != appliedBitrate {
				if err := enc.SetBitrate(int(target)); err == nil {
					appliedBitrate = target
				}
			}
			rem := a.chimeLeft.Load()
			if rem > 0 {
				a.chimeLeft.Add(-1)
			}
			for i := range audioFrameSamples {
				var s float64
				for j, f := range chords {
					s += step(&phases[j], f)
				}
				s = (s / 5) * 0.14 * (0.65 + 0.35*step(&lfo, 0.35))
				if rem > 0 {
					s += step(&chime, 880) * 0.12 * (float64(rem) / 15)
				}
				pcm[i] = float32(s)
			}
			if n, err := enc.Encode(pcm, opusBuf); err == nil && n > 0 {
				a.call.Audio.WriteOpus(opusBuf[:n], audioFrameSamples)
			}
		}
	}
}
