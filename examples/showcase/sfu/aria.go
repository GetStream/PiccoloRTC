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

	"github.com/GetStream/getstream-go-webrtc/piccolo"
	"github.com/GetStream/getstream-go-webrtc/quicmedia"
	piccolopb "github.com/GetStream/protocol/protobuf/video/sfu/piccolo"
	"github.com/pion/rtcp"
	"github.com/thesyncim/gopus"
)

const (
	ariaAudioSSRC    uint32 = 0xA121A001
	ariaAudioTrackID uint32 = 1
)

type transportConnector struct {
	tlsCfg *tls.Config
	mu     sync.Mutex
	prefer string
}

func (c *transportConnector) SetPreferred(t string) { c.mu.Lock(); c.prefer = t; c.mu.Unlock() }
func (c *transportConnector) preferred() string     { c.mu.Lock(); defer c.mu.Unlock(); return c.prefer }
func (c *transportConnector) tlsFor(host string) *tls.Config {
	cfg := piccolo.CloneTLS(c.tlsCfg)
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	return cfg
}

func (c *transportConnector) dialWSS(ctx context.Context, wssURL string) (piccolo.ReliableConn, *quicmedia.Conn, error) {
	u, err := url.Parse(wssURL)
	if err != nil {
		return nil, nil, err
	}
	cc, err := piccolo.DialWS(ctx, wssURL, c.tlsFor(u.Hostname()))
	if err != nil {
		return nil, nil, err
	}
	fc, mc := piccolo.WrapMediaTunnel(context.Background(), cc.ReliableConn())
	return fc, mc, nil
}

func (c *transportConnector) Connect(ctx context.Context, target string) (piccolo.ReliableConn, *quicmedia.Conn, error) {
	if strings.HasPrefix(strings.ToLower(target), "wss://") {
		return c.dialWSS(ctx, target)
	}
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid target %q: %w", target, err)
	}
	tlsCfg := c.tlsFor(host)
	dialTCP := func() (piccolo.ReliableConn, *quicmedia.Conn, error) {
		cc, err := piccolo.DialTCP(ctx, target, tlsCfg)
		if err != nil {
			return nil, nil, err
		}
		fc, mc := piccolo.WrapMediaTunnel(context.Background(), cc.ReliableConn())
		return fc, mc, nil
	}
	switch c.preferred() {
	case "wss":
		return c.dialWSS(ctx, "wss://"+target+wsSignalPath)
	case "tcp":
		return dialTCP()
	default:
		if cc, qc, err := piccolo.DialQUIC(ctx, target, tlsCfg); err == nil {
			return cc.ReliableConn(), quicmedia.NewConn(qc), nil
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if fc, mc, err := dialTCP(); err == nil {
			return fc, mc, nil
		}
		return c.dialWSS(ctx, "wss://"+target+wsSignalPath)
	}
}

type staticTokenProvider []byte

func (p staticTokenProvider) Token(context.Context) ([]byte, error) {
	return append([]byte(nil), p...), nil
}

// AriaPeer is a Go SDK participant streaming live Opus audio, QST1 stats, and auto-replies.
type AriaPeer struct {
	client    *piccolo.Client
	connector *transportConnector
	sessionID atomic.Value
	muted     atomic.Bool
	chimeLeft atomic.Int32
	rxPackets atomic.Uint64
	replyCh   chan []byte
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	once      sync.Once
}

func StartAriaPeer(ctx context.Context, entryURL, callCID string, ca *devCA, hub *Hub) (*AriaPeer, error) {
	tok, _ := json.Marshal(map[string]any{"user_id": "aria", "name": "Aria (Go SDK)", "roles": []string{"host"}})
	conn := &transportConnector{tlsCfg: ca.ClientTLSConfig("localhost")}
	aCtx, cancel := context.WithCancel(context.Background())
	peer := &AriaPeer{connector: conn, replyCh: make(chan []byte, 8), ctx: aCtx, cancel: cancel}

	cli := piccolo.NewClient(piccolo.ClientConfig{
		URL: entryURL, CallCID: callCID, UnifiedSessionID: "aria-go-sdk",
		ClientDetails:   &piccolopb.ClientDetails{Sdk: "getstream-go-webrtc", SdkVersion: "showcase", Os: "go", Device: "aria-peer"},
		Codecs:          []piccolopb.CodecId{piccolopb.CodecId_CODEC_ID_OPUS},
		IncludeMetadata: true, Connector: conn, Tokens: staticTokenProvider(tok),
		Listener: &ariaListener{peer: peer}, AllowMigrate: func(string) bool { return true },
	})
	peer.client = cli
	cli.SetMediaSink(&ariaMediaSink{peer: peer})
	if err := cli.Join(ctx); err != nil {
		cancel()
		return nil, fmt.Errorf("aria join: %w", err)
	}
	track := &piccolopb.Track{
		TrackId: ariaAudioTrackID, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
		Encodings: []*piccolopb.Encoding{{Codec: piccolopb.CodecId_CODEC_ID_OPUS, PayloadType: quicmedia.DefaultPayloadType, ClockRate: audioSampleRate, Channels: audioChannels}},
		Layers:    []*piccolopb.Layer{{Ssrc: ariaAudioSSRC}},
	}
	if err := cli.Publish(ctx, []*piccolopb.Track{track}); err != nil {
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
	peer.wg.Add(3)
	go peer.audioLoop()
	go peer.statsLoop()
	go peer.replyLoop()
	return peer, nil
}

func (a *AriaPeer) SessionID() string { s, _ := a.sessionID.Load().(string); return s }
func (a *AriaPeer) Close() {
	a.once.Do(func() {
		a.cancel()
		a.wg.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = a.client.Leave(ctx, nil)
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
			_ = a.client.SendEvent(ctx, "aria.reply", payload)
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
	_ = enc.SetBitrate(32000)

	pcm, opusBuf := make([]float32, audioFrameSamples), make([]byte, 512)
	rtpBuf := make([]byte, quicmedia.MinRTP+len(opusBuf))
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

	var seq uint16 = 1
	var ts uint32
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
			if a.muted.Load() {
				ts += audioFrameSamples
				continue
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
			n, err := enc.Encode(pcm, opusBuf)
			if err != nil || n <= 0 {
				continue
			}
			rtpBuf[0], rtpBuf[1] = 0x80, quicmedia.DefaultPayloadType
			binary.BigEndian.PutUint16(rtpBuf[2:4], seq)
			binary.BigEndian.PutUint32(rtpBuf[4:8], ts)
			binary.BigEndian.PutUint32(rtpBuf[8:12], ariaAudioSSRC)
			copy(rtpBuf[quicmedia.MinRTP:], opusBuf[:n])
			_ = a.client.SendRTP(rtpBuf[:quicmedia.MinRTP+n])
			seq++
			ts += audioFrameSamples
		}
	}
}

func (a *AriaPeer) statsLoop() {
	defer a.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for seq := uint64(1); ; seq++ {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
			var tracks []quicmedia.TrackRxStats
			if rx := a.rxPackets.Load(); rx > 0 {
				tracks = []quicmedia.TrackRxStats{{TrackID: 1, SourceEpoch: 1, PlayedMs: uint32(rx * 20), BufferMs: 40}}
			}
			_ = a.client.SendStats(quicmedia.StatsReport{Seq: seq, Tracks: tracks})
		}
	}
}

type ariaListener struct {
	piccolo.NopListener
	peer *AriaPeer
}

func (l *ariaListener) OnAttached(info piccolo.AttachedInfo) {
	l.peer.sessionID.Store(info.SessionID)
	slog.Info("aria attached", "session", info.SessionID, "url", info.URL, "gen", info.Generation, "epoch", info.Epoch)
}

func (l *ariaListener) OnSessionUpdate(upd *piccolopb.SessionUpdate) {
	for _, opt := range upd.GetPublishOptions().GetPublishOptions() {
		if opt != nil && opt.TrackType == piccolopb.TrackType_TRACK_TYPE_AUDIO {
			l.peer.muted.Store(opt.Paused)
		}
	}
	for _, rm := range upd.GetRemoteMutes() {
		if rm != nil && rm.TrackId == ariaAudioTrackID {
			l.peer.muted.Store(true)
		}
	}
}

func (l *ariaListener) OnCustomEvent(ev piccolo.CustomEvent) {
	switch ev.Name {
	case "chat.message":
		var msg struct{ Text string }
		_ = json.Unmarshal(ev.Data, &msg)
		reply := "Loud and clear from Aria!"
		if t := strings.TrimSpace(msg.Text); t != "" {
			reply = fmt.Sprintf("Aria heard: %q", t)
		}
		b, _ := json.Marshal(map[string]any{"text": reply, "reply_to": msg.Text, "from": "aria"})
		l.peer.chimeLeft.Store(15)
		select {
		case l.peer.replyCh <- b:
		default:
		}
	case "reaction.burst":
		var react struct{ Emoji string }
		_ = json.Unmarshal(ev.Data, &react)
		if react.Emoji == "" {
			react.Emoji = "✨"
		}
		b, _ := json.Marshal(map[string]any{"emoji": react.Emoji, "from": "aria"})
		l.peer.chimeLeft.Store(10)
		_ = l.peer.client.SendUnreliableEvent("aria.reaction", b)
	}
}

type ariaMediaSink struct{ peer *AriaPeer }

func (s *ariaMediaSink) OnRTP([]byte)                    { s.peer.rxPackets.Add(1) }
func (s *ariaMediaSink) OnRTCP([]rtcp.Packet)            {}
func (s *ariaMediaSink) OnStats(quicmedia.StatsSnapshot) {}
