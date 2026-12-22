package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GetStream/getstream-go-webrtc/quicmedia"
	"github.com/GetStream/getstream-go-webrtc/signalv2"
	signalv2pb "github.com/GetStream/protocol/protobuf/video/sfu/signalv2"
	"github.com/pion/rtcp"
	"github.com/thesyncim/gopus"
)

const (
	ariaAudioSSRC    uint32 = 0xA121A001
	ariaAudioTrackID uint32 = 1
)

// transportConnector dials a Signal v2 target using a strict CA-pinned TLS 1.3
// config. Explicit wss:// URLs dial WSS directly; otherwise it honors the
// configured preferred transport ("quic", "tcp", "wss") with fallback.
type transportConnector struct {
	tlsCfg *tls.Config

	mu      sync.Mutex
	prefer  string // "", "quic", "tcp", "wss"
}

func (c *transportConnector) SetPreferred(transport string) {
	c.mu.Lock()
	c.prefer = transport
	c.mu.Unlock()
}

func (c *transportConnector) preferred() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.prefer
}

func (c *transportConnector) Connect(ctx context.Context, target string) (signalv2.ReliableConn, *quicmedia.Conn, error) {
	pref := c.preferred()
	if strings.HasPrefix(strings.ToLower(target), "wss://") {
		return c.dialWSS(ctx, target)
	}
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid target %q: %w", target, err)
	}
	tlsCfg := signalv2.CloneTLS(c.tlsCfg)
	if tlsCfg.ServerName == "" {
		tlsCfg.ServerName = host
	}

	switch pref {
	case "wss":
		return c.dialWSS(ctx, "wss://"+target+wsSignalPath)
	case "tcp":
		cc, err := signalv2.DialTCP(ctx, target, tlsCfg)
		if err != nil {
			return nil, nil, err
		}
		fc, mc := signalv2.WrapMediaTunnel(context.Background(), cc.ReliableConn())
		return fc, mc, nil
	default:
		cc, qc, err := signalv2.DialQUIC(ctx, target, tlsCfg)
		if err == nil {
			return cc.ReliableConn(), quicmedia.NewConn(qc), nil
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		tcc, tErr := signalv2.DialTCP(ctx, target, tlsCfg)
		if tErr == nil {
			fc, mc := signalv2.WrapMediaTunnel(context.Background(), tcc.ReliableConn())
			return fc, mc, nil
		}
		return c.dialWSS(ctx, "wss://"+target+wsSignalPath)
	}
}

func (c *transportConnector) dialWSS(ctx context.Context, wssURL string) (signalv2.ReliableConn, *quicmedia.Conn, error) {
	u, err := url.Parse(wssURL)
	if err != nil {
		return nil, nil, err
	}
	tlsCfg := signalv2.CloneTLS(c.tlsCfg)
	if tlsCfg.ServerName == "" {
		tlsCfg.ServerName = u.Hostname()
	}
	cc, err := signalv2.DialWS(ctx, wssURL, tlsCfg)
	if err != nil {
		return nil, nil, err
	}
	fc, mc := signalv2.WrapMediaTunnel(context.Background(), cc.ReliableConn())
	return fc, mc, nil
}

type staticTokenProvider []byte

func (p staticTokenProvider) Token(context.Context) ([]byte, error) {
	return append([]byte(nil), p...), nil
}

// AriaPeer is a real Go Signal v2 SDK participant ("aria") that joins the call,
// streams live pure-Go Opus audio (warm ambient chord + gentle reply chime),
// sends periodic QST1 stats, replies to chat.message & reaction.burst custom
// events, and follows Migrate handovers across nodes and transports.
type AriaPeer struct {
	client    *signalv2.Client
	connector *transportConnector

	sessionID atomic.Value // string
	muted     atomic.Bool
	chimeLeft atomic.Int32 // remaining 20ms frames for subtle reply chime
	rxPackets atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
}

func StartAriaPeer(ctx context.Context, entryURL, callCID string, ca *devCA, hub *Hub) (*AriaPeer, error) {
	tokenJSON, _ := json.Marshal(map[string]any{
		"user_id": "aria",
		"name":    "Aria (Go SDK)",
		"roles":   []string{"host"},
	})
	conn := &transportConnector{
		tlsCfg: ca.ClientTLSConfig("localhost"),
	}
	aCtx, cancel := context.WithCancel(context.Background())
	peer := &AriaPeer{
		connector: conn,
		ctx:       aCtx,
		cancel:    cancel,
	}

	cli := signalv2.NewClient(signalv2.ClientConfig{
		URL:              entryURL,
		CallCID:          callCID,
		UnifiedSessionID: "aria-go-sdk",
		ClientDetails: &signalv2pb.ClientDetails{
			Sdk:        "getstream-go-webrtc",
			SdkVersion: "showcase",
			Os:         "go",
			Device:     "aria-peer",
		},
		Codecs:          []signalv2pb.CodecId{signalv2pb.CodecId_CODEC_ID_OPUS},
		IncludeMetadata: true,
		Connector:       conn,
		Tokens:          staticTokenProvider(tokenJSON),
		Listener:        &ariaListener{peer: peer},
		AllowMigrate:    func(string) bool { return true },
	})
	peer.client = cli
	cli.SetMediaSink(&ariaMediaSink{peer: peer})

	if err := cli.Join(ctx); err != nil {
		cancel()
		return nil, fmt.Errorf("aria join: %w", err)
	}

	audioTrack := &signalv2pb.Track{
		TrackId:   ariaAudioTrackID,
		TrackType: signalv2pb.TrackType_TRACK_TYPE_AUDIO,
		Encodings: []*signalv2pb.Encoding{{
			Codec:       signalv2pb.CodecId_CODEC_ID_OPUS,
			PayloadType: quicmedia.DefaultPayloadType,
			ClockRate:   audioSampleRate,
			Channels:    audioChannels,
		}},
		Layers: []*signalv2pb.Layer{{
			Ssrc: ariaAudioSSRC,
		}},
	}
	if err := cli.Publish(ctx, []*signalv2pb.Track{audioTrack}); err != nil {
		_ = cli.Leave(context.Background(), nil)
		cancel()
		return nil, fmt.Errorf("aria publish: %w", err)
	}

	if hub != nil {
		hub.SetMigrateHint(func(sid, transport string) {
			if sid == peer.SessionID() {
				conn.SetPreferred(transport)
			}
		})
	}

	peer.wg.Add(2)
	go peer.audioLoop()
	go peer.statsLoop()
	return peer, nil
}

func (a *AriaPeer) SessionID() string {
	v, _ := a.sessionID.Load().(string)
	return v
}

func (a *AriaPeer) Close() {
	a.once.Do(func() {
		a.cancel()
		a.wg.Wait()
		leaveCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = a.client.Leave(leaveCtx, nil)
		cancel()
	})
}

func (a *AriaPeer) audioLoop() {
	defer a.wg.Done()

	enc, err := gopus.NewEncoder(gopus.EncoderConfig{
		SampleRate:  audioSampleRate,
		Channels:    audioChannels,
		Application: gopus.ApplicationAudio,
	})
	if err != nil {
		slog.Error("aria gopus encoder init failed", "err", err)
		return
	}
	_ = enc.SetBitrate(32000)

	pcm := make([]float32, audioFrameSamples)
	opusBuf := make([]byte, 512)
	rtpBuf := make([]byte, quicmedia.MinRTP+len(opusBuf))

	// Warm Cmaj9 chord frequencies (Hz): C4, E4, G4, B4, D5.
	chordFreqs := [5]float64{261.63, 329.63, 392.00, 493.88, 587.33}
	var phases [5]float64
	var lfoPhase float64
	var chimePhase float64

	var seq uint16 = 1
	var timestamp uint32

	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
			if a.muted.Load() {
				timestamp += audioFrameSamples
				continue
			}

			chimeRem := a.chimeLeft.Load()
			if chimeRem > 0 {
				a.chimeLeft.Add(-1)
			}

			for i := range audioFrameSamples {
				// Gentle slow breathing envelope (~0.35 Hz) around -18 dBFS.
				lfo := 0.65 + 0.35*math.Sin(lfoPhase)
				lfoPhase += 2 * math.Pi * 0.35 / audioSampleRate
				if lfoPhase >= 2*math.Pi {
					lfoPhase -= 2 * math.Pi
				}

				var sample float64
				for j, f := range chordFreqs {
					sample += math.Sin(phases[j])
					phases[j] += 2 * math.Pi * f / audioSampleRate
					if phases[j] >= 2*math.Pi {
						phases[j] -= 2 * math.Pi
					}
				}
				sample = (sample / float64(len(chordFreqs))) * 0.14 * lfo

				if chimeRem > 0 {
					// Subtle warm bell overtone (A5 = 880 Hz) fading out smoothly.
					env := float64(chimeRem) / 15.0
					sample += math.Sin(chimePhase) * 0.12 * env
					chimePhase += 2 * math.Pi * 880.0 / audioSampleRate
					if chimePhase >= 2*math.Pi {
						chimePhase -= 2 * math.Pi
					}
				}
				pcm[i] = float32(sample)
			}

			n, err := enc.Encode(pcm, opusBuf)
			if err != nil || n <= 0 {
				continue
			}

			// Build RTP v2 packet header (12 bytes) + Opus payload.
			rtpBuf[0] = 0x80
			rtpBuf[1] = quicmedia.DefaultPayloadType
			binary.BigEndian.PutUint16(rtpBuf[2:4], seq)
			binary.BigEndian.PutUint32(rtpBuf[4:8], timestamp)
			binary.BigEndian.PutUint32(rtpBuf[8:12], ariaAudioSSRC)
			copy(rtpBuf[quicmedia.MinRTP:], opusBuf[:n])

			_ = a.client.SendRTP(rtpBuf[:quicmedia.MinRTP+n])
			seq++
			timestamp += audioFrameSamples
		}
	}
}

func (a *AriaPeer) statsLoop() {
	defer a.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var seq uint64
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
			seq++
			rx := a.rxPackets.Load()
			var tracks []quicmedia.TrackRxStats
			if rx > 0 {
				tracks = []quicmedia.TrackRxStats{{
					TrackID:     1,
					SourceEpoch: 1,
					PlayedMs:    uint32(rx * 20),
					BufferMs:    40,
				}}
			}
			_ = a.client.SendStats(quicmedia.StatsReport{
				Seq:    seq,
				Tracks: tracks,
			})
		}
	}
}

type ariaListener struct {
	signalv2.NopListener
	peer *AriaPeer
}

func (l *ariaListener) OnAttached(info signalv2.AttachedInfo) {
	l.peer.sessionID.Store(info.SessionID)
	slog.Info("aria attached", "session", info.SessionID, "url", info.URL, "gen", info.Generation, "epoch", info.Epoch)
}

func (l *ariaListener) OnSessionUpdate(upd *signalv2pb.SessionUpdate) {
	if upd == nil {
		return
	}
	if opts := upd.GetPublishOptions(); opts != nil {
		for _, opt := range opts.PublishOptions {
			if opt != nil && opt.TrackType == signalv2pb.TrackType_TRACK_TYPE_AUDIO {
				l.peer.muted.Store(opt.Paused)
			}
		}
		return
	}
	for _, rm := range upd.RemoteMutes {
		if rm != nil && rm.TrackId == ariaAudioTrackID {
			l.peer.muted.Store(true)
		}
	}
}

func (l *ariaListener) OnCustomEvent(ev *signalv2pb.CustomEvent) {
	if ev == nil {
		return
	}
	switch ev.Name {
	case "chat.message":
		var msg struct {
			Text string `json:"text"`
			From string `json:"from"`
		}
		_ = json.Unmarshal(ev.Data, &msg)
		replyText := "Loud and clear from Aria!"
		if strings.TrimSpace(msg.Text) != "" {
			replyText = fmt.Sprintf("Aria heard: %q", strings.TrimSpace(msg.Text))
		}
		replyPayload, _ := json.Marshal(map[string]any{
			"text":     replyText,
			"reply_to": msg.Text,
			"from":     "aria",
		})
		l.peer.chimeLeft.Store(15)
		go func() {
			ctx, cancel := context.WithTimeout(l.peer.ctx, 2*time.Second)
			defer cancel()
			_ = l.peer.client.SendEvent(ctx, "aria.reply", replyPayload)
		}()

	case "reaction.burst":
		var react struct {
			Emoji string `json:"emoji"`
		}
		_ = json.Unmarshal(ev.Data, &react)
		emoji := react.Emoji
		if emoji == "" {
			emoji = "✨"
		}
		replyPayload, _ := json.Marshal(map[string]any{
			"emoji": emoji,
			"from":  "aria",
		})
		l.peer.chimeLeft.Store(10)
		_ = l.peer.client.SendUnreliableEvent("aria.reaction", replyPayload)
	}
}

type ariaMediaSink struct {
	peer *AriaPeer
}

func (s *ariaMediaSink) OnRTP(_ []byte) {
	s.peer.rxPackets.Add(1)
}

func (s *ariaMediaSink) OnRTCP(_ []rtcp.Packet)          {}
func (s *ariaMediaSink) OnStats(_ quicmedia.StatsSnapshot) {}
