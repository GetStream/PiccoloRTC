package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/pion/rtcp"
	"github.com/thesyncim/gopus"
)

type showcaseEnv struct {
	ca      *devCA
	hub     *Hub
	aria    *AriaPeer
	ctrlSrv *httptest.Server
}

func startShowcaseEnv(t *testing.T) *showcaseEnv {
	t.Helper()

	ca, err := newDevCA()
	if err != nil {
		t.Fatalf("newDevCA: %v", err)
	}
	hub, err := NewHub("default:test-showcase", "127.0.0.1:0", "127.0.0.1:0", ca)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	ctrlSrv := httptest.NewServer(newControlHandler(hub, ca))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	aria, err := StartAriaPeer(ctx, hub.Node("sfu-a").Addr(), "default:test-showcase", ca, hub)
	if err != nil {
		ctrlSrv.Close()
		hub.Close()
		t.Fatalf("StartAriaPeer: %v", err)
	}

	env := &showcaseEnv{
		ca:      ca,
		hub:     hub,
		aria:    aria,
		ctrlSrv: ctrlSrv,
	}
	t.Cleanup(func() {
		aria.Close()
		ctrlSrv.Close()
		hub.Close()
	})
	return env
}

func (e *showcaseEnv) getStatus(t *testing.T) statusResponseJSON {
	t.Helper()
	resp, err := http.Get(e.ctrlSrv.URL + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /status status=%d", resp.StatusCode)
	}
	var st statusResponseJSON
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /status: %v", err)
	}
	return st
}

func (e *showcaseEnv) postJSON(t *testing.T, path string, body any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	resp, err := http.Post(e.ctrlSrv.URL+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	respBytes, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status=%d body=%s", path, resp.StatusCode, string(respBytes))
	}
	var out map[string]any
	if err := json.Unmarshal(respBytes, &out); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return out
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

type telemetryEvent struct {
	Seq               uint32 `json:"seq"`
	DominantSpeakerID uint32 `json:"dominant_speaker_id"`
	Participants      []struct {
		ParticipantID uint32 `json:"participant_id"`
		ConnQuality   uint8  `json:"conn_quality"`
		IsSpeaking    bool   `json:"is_speaking"`
		AudioLevel    uint8  `json:"audio_level"`
	} `json:"participants"`
}

type testPeer struct {
	client    *piccolo.Client
	connector *hintedConnector

	mu          sync.Mutex
	attached    piccolo.AttachedInfo
	attachCount int
	lastSnap    piccolo.CallSnapshot
	lastGrants  *piccolopb.CallGrants
	closedCode  piccolopb.CloseCode
	closed      bool
	customs     []piccolo.CustomEvent
	telemetry   []telemetryEvent

	rtpCount  atomic.Uint64
	lastRTPMu sync.Mutex
	lastRTP   []byte
}

func (p *testPeer) OnAttached(info piccolo.AttachedInfo) {
	p.mu.Lock()
	p.attached = info
	p.attachCount++
	if info.SessionUpdate != nil && info.SessionUpdate.Grants != nil {
		p.lastGrants = info.SessionUpdate.Grants
	}
	p.mu.Unlock()
}

func (p *testPeer) OnStateChanged(snap piccolo.CallSnapshot) {
	p.mu.Lock()
	p.lastSnap = snap
	p.mu.Unlock()
}

func (p *testPeer) OnSessionUpdate(upd *piccolopb.SessionUpdate) {
	if upd == nil {
		return
	}
	p.mu.Lock()
	if upd.Grants != nil {
		p.lastGrants = upd.Grants
	}
	p.mu.Unlock()
}

func (p *testPeer) OnClosed(code piccolopb.CloseCode) {
	p.mu.Lock()
	p.closed = true
	p.closedCode = code
	p.mu.Unlock()
}

func (p *testPeer) OnCustomEvent(ev piccolo.CustomEvent) {
	p.mu.Lock()
	if ev.Name == "call.telemetry" {
		var tele telemetryEvent
		if json.Unmarshal(ev.Data, &tele) == nil {
			p.telemetry = append(p.telemetry, tele)
		}
	} else {
		p.customs = append(p.customs, piccolo.CustomEvent{
			Name: ev.Name,
			Data: append([]byte(nil), ev.Data...),
		})
	}
	p.mu.Unlock()
}

func (p *testPeer) OnRTP(pkt []byte) {
	p.rtpCount.Add(1)
	p.lastRTPMu.Lock()
	p.lastRTP = append(p.lastRTP[:0], pkt...)
	p.lastRTPMu.Unlock()
}

func (p *testPeer) OnRTCP([]rtcp.Packet)            {}
func (p *testPeer) OnStats(quicmedia.StatsSnapshot) {}

func (p *testPeer) sessionID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.attached.SessionID
}

func (p *testPeer) latestTelemetry() (telemetryEvent, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.telemetry) == 0 {
		return telemetryEvent{}, false
	}
	return p.telemetry[len(p.telemetry)-1], true
}

func (p *testPeer) findCustom(name string) (piccolo.CustomEvent, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := len(p.customs) - 1; i >= 0; i-- {
		if p.customs[i].Name == name {
			return p.customs[i], true
		}
	}
	return piccolo.CustomEvent{}, false
}

func (p *testPeer) lastRTPPacket() []byte {
	p.lastRTPMu.Lock()
	defer p.lastRTPMu.Unlock()
	return append([]byte(nil), p.lastRTP...)
}

func joinTestPeer(t *testing.T, env *showcaseEnv, userID, name, nodeID, preferTransport string) *testPeer {
	return joinTestPeerWithRoles(t, env, userID, name, nodeID, preferTransport, nil)
}

func joinTestPeerWithRoles(t *testing.T, env *showcaseEnv, userID, name, nodeID, preferTransport string, roles []string) *testPeer {
	t.Helper()
	return joinTestPeerAt(t, env, userID, name, env.hub.Node(nodeID).Addr(), preferTransport, roles)
}

func joinTestPeerAt(t *testing.T, env *showcaseEnv, userID, name, addr, preferTransport string, roles []string) *testPeer {
	t.Helper()
	identity := map[string]any{
		"user_id": userID,
		"name":    name,
	}
	if len(roles) > 0 {
		identity["roles"] = roles
	}
	tok, _ := json.Marshal(identity)
	conn := &hintedConnector{tlsCfg: env.ca.ClientTLSConfig("localhost")}
	conn.SetPreferred(preferTransport)
	peer := &testPeer{connector: conn}
	cli := piccolo.NewClient(piccolo.ClientConfig{
		URL:             addr,
		CallCID:         "default:test-showcase",
		Codecs:          []piccolopb.CodecId{piccolopb.CodecId_CODEC_ID_OPUS},
		IncludeMetadata: true,
		Connector:       conn,
		Tokens:          piccolo.StaticToken(tok),
		Listener:        peer,
		AllowMigrate:    func(string) bool { return true },
	})
	peer.client = cli
	cli.SetMediaSink(peer)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cli.Join(ctx); err != nil {
		t.Fatalf("joinTestPeer(%s): %v", userID, err)
	}
	t.Cleanup(func() {
		lCtx, lCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cli.Leave(lCtx, nil)
		lCancel()
	})
	return peer
}

func findSession(st statusResponseJSON, sid string) (sessionStatusJSON, bool) {
	for _, s := range st.Sessions {
		if s.SessionID == sid {
			return s, true
		}
	}
	return sessionStatusJSON{}, false
}

func TestShowcaseCAAndStatusAndAriaAudio(t *testing.T) {
	env := startShowcaseEnv(t)

	// 1. Verify GET /ca.der returns valid CA cert.
	resp, err := http.Get(env.ctrlSrv.URL + "/ca.der")
	if err != nil {
		t.Fatalf("GET /ca.der: %v", err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/pkix-cert" {
		t.Fatalf("unexpected Content-Type %q", ct)
	}
	caDER, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /ca.der: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil || !caCert.IsCA {
		t.Fatalf("invalid CA cert from /ca.der: err=%v isCA=%v", err, caCert != nil && caCert.IsCA)
	}

	// 2. Verify GET /status lists sfu-a, sfu-b, and aria attached & publishing.
	st := env.getStatus(t)
	if st.CallCID != "default:test-showcase" {
		t.Fatalf("unexpected call_cid %q", st.CallCID)
	}
	if len(st.Nodes) != 2 || st.Nodes[0].ID != "sfu-a" || st.Nodes[1].ID != "sfu-b" {
		t.Fatalf("unexpected nodes: %+v", st.Nodes)
	}
	ariaSess, _ := findSession(st, env.aria.SessionID())
	waitUntil(t, 2*time.Second, "aria published audio track in /status", func() bool {
		as, ok := findSession(env.getStatus(t), env.aria.SessionID())
		if !ok {
			return false
		}
		ariaSess = as
		return as.UserID == "aria" && as.Node == "sfu-a" && as.CanPublishAudio && len(as.PublishedTracks) == 1
	})

	// 3. Second Go SDK peer joins and receives Aria's live Opus RTP + call.telemetry.
	alice := joinTestPeer(t, env, "alice", "Alice", "sfu-a", "quic")
	waitUntil(t, 3*time.Second, "alice to receive Aria's Opus RTP frames", func() bool {
		return alice.rtpCount.Load() >= 5
	})

	// Decode an actual forwarded RTP packet from Aria with gopus to verify real audio.
	// Over QUIC, Aria sends RFC 2198 RED (PT 63) by default; unwrap the primary Opus frame.
	pkt := alice.lastRTPPacket()
	payload, ok := quicmedia.RTPPayload(pkt)
	if !ok || len(payload) == 0 {
		t.Fatalf("invalid RTP payload from Aria: len=%d", len(pkt))
	}
	if pkt[1]&0x7f == quicmedia.REDPayloadType {
		payload = quicmedia.REDPrimaryPayload(payload)
		if len(payload) == 0 {
			t.Fatalf("invalid RED primary payload from Aria: len=%d", len(pkt))
		}
	}
	dec, err := gopus.NewDecoder(gopus.DefaultDecoderConfig(audioSampleRate, audioChannels))
	if err != nil {
		t.Fatalf("gopus.NewDecoder: %v", err)
	}
	pcm := make([]float32, 5760)
	n, err := dec.Decode(payload, pcm)
	if err != nil || n != audioFrameSamples {
		t.Fatalf("decode Aria Opus frame failed: n=%d err=%v", n, err)
	}
	var sumSq float64
	for i := range n {
		sumSq += float64(pcm[i]) * float64(pcm[i])
	}
	if rms := math.Sqrt(sumSq / float64(n)); rms <= 0.005 {
		t.Fatalf("expected non-silent decoded Opus audio from Aria, got rms=%f", rms)
	}

	// Verify call.telemetry arrives over FlowEphemeral with Aria speaking & audio_level > 0.
	waitUntil(t, 3*time.Second, "call.telemetry with Aria speaking", func() bool {
		tele, ok := alice.latestTelemetry()
		if !ok || tele.DominantSpeakerID != ariaSess.ParticipantID {
			return false
		}
		for _, p := range tele.Participants {
			if p.ParticipantID == ariaSess.ParticipantID && p.IsSpeaking && p.AudioLevel > 0 {
				return true
			}
		}
		return false
	})
}

// delayedUDP forwards datagrams to dst and back, each way taking oneWay.
func delayedUDP(t *testing.T, dst string, oneWay time.Duration) string {
	t.Helper()
	front, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	back, err := net.Dial("udp", dst)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = front.Close(); _ = back.Close() })
	type datagram struct {
		due time.Time
		b   []byte
	}
	var client atomic.Value
	forward := func(read func([]byte) (int, error), write func([]byte)) {
		q := make(chan datagram, 1024)
		defer close(q)
		go func() {
			for d := range q {
				time.Sleep(time.Until(d.due))
				write(d.b)
			}
		}()
		buf := make([]byte, 2048)
		for {
			n, err := read(buf)
			if err != nil {
				return
			}
			q <- datagram{time.Now().Add(oneWay), append([]byte(nil), buf[:n]...)}
		}
	}
	go forward(func(b []byte) (int, error) {
		n, from, err := front.ReadFrom(b)
		if err == nil {
			client.Store(from)
		}
		return n, err
	}, func(b []byte) { _, _ = back.Write(b) })
	go forward(back.Read, func(b []byte) {
		if addr, ok := client.Load().(net.Addr); ok {
			_, _ = front.WriteTo(b, addr)
		}
	})
	return front.LocalAddr().String()
}

func TestAudioSentBeforeAttachedReachesOthers(t *testing.T) {
	env := startShowcaseEnv(t)
	listener := joinTestPeer(t, env, "listener", "Listener", "sfu-a", "quic")

	const ssrc = 0x0EA12700
	var heard atomic.Int64
	listener.client.SetMediaSink(&countSSRC{testPeer: listener, ssrc: ssrc, n: &heard})

	conn := &hintedConnector{tlsCfg: env.ca.ClientTLSConfig("localhost")}
	conn.SetPreferred("quic")
	call := piccolo.NewCall(piccolo.CallConfig{
		URL:       delayedUDP(t, env.hub.Node("sfu-a").Addr(), 40*time.Millisecond),
		CallCID:   "default:test-showcase",
		Connector: conn,
		Tokens:    piccolo.StaticToken([]byte(`{"user_id":"speaker","name":"Speaker"}`)),
		Audio:     piccolo.CallAudioConfig{Publish: true, SSRC: ssrc},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joined := make(chan error, 1)
	go func() { joined <- call.Join(ctx) }()

	sent := int64(0)
	for waiting := true; waiting; {
		select {
		case err := <-joined:
			if err != nil {
				t.Fatalf("join: %v", err)
			}
			waiting = false
		case <-time.After(5 * time.Millisecond):
			if call.Audio.WriteOpus([]byte{0x78, 1, 2, 3}, 960) {
				sent++
			}
		}
	}
	defer func() { _ = call.Leave(ctx) }()
	if sent == 0 {
		t.Fatal("no audio left before Attached")
	}
	waitUntil(t, 2*time.Second, "all early audio at the other participant", func() bool { return heard.Load() == sent })
}

type countSSRC struct {
	*testPeer
	ssrc uint32
	n    *atomic.Int64
}

func (c *countSSRC) OnRTP(pkt []byte) {
	if len(pkt) >= 12 && binary.BigEndian.Uint32(pkt[8:12]) == c.ssrc {
		c.n.Add(1)
	}
}

func TestShowcaseMigrationCrossNodeAndTransport(t *testing.T) {
	env := startShowcaseEnv(t)
	alice := joinTestPeer(t, env, "alice", "Alice", "sfu-a", "quic")

	waitUntil(t, 3*time.Second, "initial RTP on sfu-a QUIC", func() bool {
		return alice.rtpCount.Load() >= 3
	})

	// 1. Migrate Alice from sfu-a (QUIC) -> sfu-b (WSS).
	res := env.postJSON(t, "/migrate", map[string]any{
		"session_id": alice.sessionID(),
		"target":     "sfu-b",
		"transport":  "wss",
	})
	if res["url"] != env.hub.Node("sfu-b").WSSURL() {
		t.Fatalf("expected wss target URL %q, got %v", env.hub.Node("sfu-b").WSSURL(), res["url"])
	}
	waitUntil(t, 5*time.Second, "alice migrated to sfu-b over wss", func() bool {
		s, ok := findSession(env.getStatus(t), alice.sessionID())
		return ok && s.Node == "sfu-b" && s.Transport == "wss" && s.Generation >= 2
	})
	before := alice.rtpCount.Load()
	waitUntil(t, 3*time.Second, "RTP continues over sfu-b WSS tunnel", func() bool {
		return alice.rtpCount.Load() >= before+5
	})

	// 2. Migrate Alice from sfu-b (WSS) -> sfu-a (TCP).
	alice.connector.SetPreferred("tcp")
	res = env.postJSON(t, "/migrate", map[string]any{
		"session_id": alice.sessionID(),
		"target":     "sfu-a",
		"transport":  "tcp",
	})
	if res["url"] != env.hub.Node("sfu-a").Addr() {
		t.Fatalf("expected host:port URL %q, got %v", env.hub.Node("sfu-a").Addr(), res["url"])
	}
	waitUntil(t, 5*time.Second, "alice migrated to sfu-a over tcp", func() bool {
		s, ok := findSession(env.getStatus(t), alice.sessionID())
		return ok && s.Node == "sfu-a" && s.Transport == "tcp" && s.Generation >= 3
	})
	before = alice.rtpCount.Load()
	waitUntil(t, 3*time.Second, "RTP continues over sfu-a TCP tunnel", func() bool {
		return alice.rtpCount.Load() >= before+5
	})

	// 3. Migrate Aria from sfu-a (QUIC) -> sfu-b (TCP) and back to sfu-a (QUIC).
	env.postJSON(t, "/migrate", map[string]any{
		"session_id": env.aria.SessionID(),
		"target":     "sfu-b",
		"transport":  "tcp",
	})
	waitUntil(t, 5*time.Second, "aria migrated to sfu-b over tcp", func() bool {
		s, ok := findSession(env.getStatus(t), env.aria.SessionID())
		return ok && s.Node == "sfu-b" && s.Transport == "tcp" && s.Generation >= 2
	})
	before = alice.rtpCount.Load()
	waitUntil(t, 3*time.Second, "alice still hears Aria after Aria migrated to sfu-b", func() bool {
		return alice.rtpCount.Load() >= before+5
	})

	env.postJSON(t, "/migrate", map[string]any{
		"session_id": env.aria.SessionID(),
		"target":     "sfu-a",
		"transport":  "quic",
	})
	waitUntil(t, 5*time.Second, "aria migrated back to sfu-a over quic", func() bool {
		s, ok := findSession(env.getStatus(t), env.aria.SessionID())
		return ok && s.Node == "sfu-a" && s.Transport == "quic" && s.Generation >= 3
	})
}

func TestShowcaseModeration(t *testing.T) {
	env := startShowcaseEnv(t)
	alice := joinTestPeer(t, env, "alice", "Alice", "sfu-a", "quic")
	ariaSID := env.aria.SessionID()

	waitUntil(t, 3*time.Second, "alice receives Aria audio before mute", func() bool {
		return alice.rtpCount.Load() >= 3
	})

	// 1. Mute Aria -> status muted=true, CallState track muted=true, RTP stops.
	env.postJSON(t, "/moderate", map[string]any{"session_id": ariaSID, "action": "mute"})
	waitUntil(t, 3*time.Second, "aria muted in status and CallState", func() bool {
		s, ok := findSession(env.getStatus(t), ariaSID)
		if !ok || !s.Muted {
			return false
		}
		snap := alice.client.Snapshot()
		for _, p := range snap.Participants {
			if p.SessionID == ariaSID && len(p.Tracks) > 0 && p.Tracks[0].Muted {
				return true
			}
		}
		return false
	})
	// Confirm Aria stopped forwarding RTP while muted.
	time.Sleep(120 * time.Millisecond)
	frozen := alice.rtpCount.Load()
	time.Sleep(150 * time.Millisecond)
	if alice.rtpCount.Load() != frozen {
		t.Fatalf("expected RTP to stop while Aria muted (before=%d after=%d)", frozen, alice.rtpCount.Load())
	}

	// 2. Unmute Aria -> RTP resumes.
	env.postJSON(t, "/moderate", map[string]any{"session_id": ariaSID, "action": "unmute"})
	waitUntil(t, 3*time.Second, "aria unmuted and RTP resumed", func() bool {
		s, ok := findSession(env.getStatus(t), ariaSID)
		return ok && !s.Muted && alice.rtpCount.Load() >= frozen+3
	})

	// 3. Pin / unpin Aria.
	ariaSess, _ := findSession(env.getStatus(t), ariaSID)
	env.postJSON(t, "/moderate", map[string]any{"session_id": ariaSID, "action": "pin"})
	waitUntil(t, 3*time.Second, "aria pinned", func() bool {
		s, ok := findSession(env.getStatus(t), ariaSID)
		if !ok || !s.Pinned {
			return false
		}
		for _, pid := range alice.client.Snapshot().Pins {
			if pid == ariaSess.ParticipantID {
				return true
			}
		}
		return false
	})
	env.postJSON(t, "/moderate", map[string]any{"session_id": ariaSID, "action": "unpin"})
	waitUntil(t, 3*time.Second, "aria unpinned", func() bool {
		s, ok := findSession(env.getStatus(t), ariaSID)
		return ok && !s.Pinned && len(alice.client.Snapshot().Pins) == 0
	})

	// 4. Backstage on / off for Alice.
	env.postJSON(t, "/moderate", map[string]any{"session_id": alice.sessionID(), "action": "backstage_on"})
	waitUntil(t, 3*time.Second, "alice backstage_on", func() bool {
		s, ok := findSession(env.getStatus(t), alice.sessionID())
		return ok && s.Backstage
	})
	env.postJSON(t, "/moderate", map[string]any{"session_id": alice.sessionID(), "action": "backstage_off"})
	waitUntil(t, 3*time.Second, "alice backstage_off", func() bool {
		s, ok := findSession(env.getStatus(t), alice.sessionID())
		return ok && !s.Backstage
	})

	// 5. Kick Alice -> terminal KICKED close + removed from status.
	env.postJSON(t, "/moderate", map[string]any{"session_id": alice.sessionID(), "action": "kick"})
	waitUntil(t, 3*time.Second, "alice receives KICKED", func() bool {
		alice.mu.Lock()
		defer alice.mu.Unlock()
		return alice.closed && alice.closedCode == piccolopb.CloseCode_CLOSE_CODE_KICKED
	})
	waitUntil(t, 3*time.Second, "alice removed from status", func() bool {
		_, ok := findSession(env.getStatus(t), alice.sessionID())
		return !ok
	})
}

func TestShowcasePermissionsQualityEventsAndQST1(t *testing.T) {
	env := startShowcaseEnv(t)
	alice := joinTestPeerWithRoles(t, env, "alice", "Alice", "sfu-a", "quic", []string{"listener"})

	// Explicit listener peer starts with can_publish_audio = false.
	s, ok := findSession(env.getStatus(t), alice.sessionID())
	if !ok || s.CanPublishAudio {
		t.Fatalf("expected listener peer to start with can_publish_audio=false, got %+v", s)
	}

	// 1. Permission request -> pending_permissions -> approve -> can_publish_audio=true + permission.granted.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := alice.client.SendEvent(ctx, "permission.request", []byte(`{"reason":"Ready to demo"}`)); err != nil {
		t.Fatalf("SendEvent permission.request: %v", err)
	}
	waitUntil(t, 3*time.Second, "pending permission recorded", func() bool {
		st := env.getStatus(t)
		for _, p := range st.PendingPermissions {
			if p.SessionID == alice.sessionID() && p.Reason == "Ready to demo" {
				return true
			}
		}
		return false
	})
	env.postJSON(t, "/permission", map[string]any{
		"session_id": alice.sessionID(),
		"action":     "approve",
	})
	waitUntil(t, 3*time.Second, "permission approved and granted event delivered", func() bool {
		st := env.getStatus(t)
		if len(st.PendingPermissions) != 0 {
			return false
		}
		as, ok := findSession(st, alice.sessionID())
		if !ok || !as.CanPublishAudio {
			return false
		}
		alice.mu.Lock()
		granted := alice.lastGrants != nil && alice.lastGrants.CanPublishAudio
		alice.mu.Unlock()
		_, evOK := alice.findCustom("permission.granted")
		return granted && evOK
	})

	// 1b. Permission deny flow on a second listener peer.
	bob := joinTestPeerWithRoles(t, env, "bob", "Bob", "sfu-b", "tcp", []string{"listener"})
	if err := bob.client.SendEvent(ctx, "permission.request", []byte(`{"reason":"Test deny"}`)); err != nil {
		t.Fatalf("bob SendEvent permission.request: %v", err)
	}
	waitUntil(t, 3*time.Second, "bob pending permission recorded", func() bool {
		for _, p := range env.getStatus(t).PendingPermissions {
			if p.SessionID == bob.sessionID() {
				return true
			}
		}
		return false
	})
	env.postJSON(t, "/permission", map[string]any{
		"session_id": bob.sessionID(),
		"action":     "deny",
	})
	waitUntil(t, 3*time.Second, "bob permission denied", func() bool {
		st := env.getStatus(t)
		if len(st.PendingPermissions) != 0 {
			return false
		}
		bs, ok := findSession(st, bob.sessionID())
		_, denied := bob.findCustom("permission.denied")
		return ok && !bs.CanPublishAudio && denied
	})

	// 2. Quality override reflected in /status and call.telemetry.
	env.postJSON(t, "/quality", map[string]any{"level": "poor"})
	waitUntil(t, 3*time.Second, "quality_override=poor reflected in telemetry", func() bool {
		st := env.getStatus(t)
		if st.QualityOverride != "poor" {
			return false
		}
		tele, ok := alice.latestTelemetry()
		if !ok || len(tele.Participants) == 0 {
			return false
		}
		return tele.Participants[0].ConnQuality == 0
	})
	env.postJSON(t, "/quality", map[string]any{"level": "fair"})
	waitUntil(t, 3*time.Second, "quality_override=fair reflected in telemetry", func() bool {
		tele, ok := alice.latestTelemetry()
		return ok && len(tele.Participants) > 0 && tele.Participants[0].ConnQuality == 1
	})

	// 3. Reliable chat.message -> aria.reply.
	if err := alice.client.SendEvent(ctx, "chat.message", []byte(`{"text":"hello aria","from":"alice"}`)); err != nil {
		t.Fatalf("SendEvent chat.message: %v", err)
	}
	waitUntil(t, 3*time.Second, "aria.reply received", func() bool {
		ev, ok := alice.findCustom("aria.reply")
		if !ok {
			return false
		}
		var body map[string]any
		return json.Unmarshal(ev.Data, &body) == nil && body["reply_to"] == "hello aria"
	})

	// 4. Unreliable reaction.burst -> aria.reaction.
	if ok := alice.client.SendUnreliableEvent("reaction.burst", []byte(`{"emoji":"🔥"}`)); !ok {
		t.Fatalf("SendUnreliableEvent reaction.burst returned false")
	}
	waitUntil(t, 3*time.Second, "aria.reaction received", func() bool {
		ev, ok := alice.findCustom("aria.reaction")
		if !ok {
			return false
		}
		var body map[string]any
		return json.Unmarshal(ev.Data, &body) == nil && body["emoji"] == "🔥" && body["from"] == "aria"
	})

	// 5. QST1 stats receipt populates last_qst1.
	if err := alice.client.SendStats(quicmedia.StatsReport{
		Seq: 1,
		Tracks: []quicmedia.TrackRxStats{{
			TrackID:     1,
			SourceEpoch: 1,
			PlayedMs:    1200,
			BufferMs:    40,
		}},
		MaxGlitchMs: 12,
	}); err != nil {
		t.Fatalf("SendStats: %v", err)
	}
	waitUntil(t, 3*time.Second, "last_qst1 populated in /status", func() bool {
		as, ok := findSession(env.getStatus(t), alice.sessionID())
		return ok && as.LastQST1 != nil && as.LastQST1.Seq == 1 && as.LastQST1.MaxGlitchMs == 12 &&
			len(as.LastQST1.Tracks) == 1 && as.LastQST1.Tracks[0].PlayedMs == 1200
	})
}

func TestLargeReliableCustomEvent48KiBRoundTrip(t *testing.T) {
	env := startShowcaseEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	alice := joinTestPeer(t, env, "alice", "Alice", "sfu-a", "quic")
	bob := joinTestPeer(t, env, "bob", "Bob", "sfu-a", "tcp")
	carol := joinTestPeer(t, env, "carol", "Carol", "sfu-a", "wss")

	payload := make([]byte, 48*1024)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}

	// QUIC uni-stream sender -> TCP & WSS 0x30 fragment receivers.
	if err := alice.client.SendEvent(ctx, "large.from-quic", payload); err != nil {
		t.Fatalf("alice SendEvent 48KiB: %v", err)
	}
	// TCP 0x30 fragment sender -> QUIC uni-stream & WSS 0x30 fragment receivers.
	if err := bob.client.SendEvent(ctx, "large.from-tcp", payload); err != nil {
		t.Fatalf("bob SendEvent 48KiB: %v", err)
	}
	// WSS 0x30 fragment sender -> QUIC uni-stream & TCP 0x30 fragment receivers.
	if err := carol.client.SendEvent(ctx, "large.from-wss", payload); err != nil {
		t.Fatalf("carol SendEvent 48KiB: %v", err)
	}

	for _, check := range []struct {
		peer *testPeer
		name string
	}{
		{bob, "large.from-quic"},
		{carol, "large.from-quic"},
		{alice, "large.from-tcp"},
		{carol, "large.from-tcp"},
		{alice, "large.from-wss"},
		{bob, "large.from-wss"},
	} {
		waitUntil(t, 5*time.Second, check.name+" delivered intact", func() bool {
			ev, ok := check.peer.findCustom(check.name)
			return ok && bytes.Equal(ev.Data, payload)
		})
	}
}

func TestShowcaseHitlessThreeNodeMigrationAndDrain(t *testing.T) {
	ca, err := newDevCA()
	if err != nil {
		t.Fatalf("newDevCA: %v", err)
	}
	hub, err := NewHub(defaultCallCID, "127.0.0.1:0", "127.0.0.1:0", ca, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewHub 3-node: %v", err)
	}
	defer hub.Close()

	ctrlSrv := httptest.NewServer(newControlHandler(hub, ca))
	defer ctrlSrv.Close()
	aria, err := StartAriaPeer(context.Background(), hub.Node("sfu-a").Addr(), defaultCallCID, ca, hub)
	if err != nil {
		t.Fatalf("StartAriaPeer: %v", err)
	}
	defer aria.Close()

	env := &showcaseEnv{hub: hub, ca: ca, ctrlSrv: ctrlSrv, aria: aria}
	alice := joinTestPeer(t, env, "alice", "Alice", "sfu-a", "quic")
	bob := joinTestPeer(t, env, "bob", "Bob", "sfu-a", "quic")

	waitUntil(t, 3*time.Second, "alice receives Aria RTP on sfu-a", func() bool {
		return alice.rtpCount.Load() >= 5
	})

	// Migrate Alice sfu-a -> sfu-b -> sfu-c -> sfu-a via coordinator + prewarm.
	for _, target := range []string{"sfu-b", "sfu-c", "sfu-a"} {
		res := env.postJSON(t, "/migrate", map[string]any{
			"session_id": alice.sessionID(),
			"target":     target,
			"transport":  "quic",
		})
		if res["ok"] != true {
			t.Fatalf("migrate to %s failed: %v", target, res)
		}
		waitUntil(t, 5*time.Second, "alice moved to "+target, func() bool {
			s, ok := findSession(env.getStatus(t), alice.sessionID())
			return ok && s.Node == target
		})
	}
	if hub.prewarmsCompleted.Load() < 3 || hub.migrationsCompleted.Load() < 3 {
		t.Fatalf("expected >= 3 prewarms & migrations, got prewarms=%d migrations=%d",
			hub.prewarmsCompleted.Load(), hub.migrationsCompleted.Load())
	}

	// Drain sfu-a: Alice, Bob, and Aria must all leave sfu-a across sfu-b / sfu-c.
	env.postJSON(t, "/drain", map[string]any{"node": "sfu-a", "transport": "quic"})
	waitUntil(t, 5*time.Second, "sfu-a drained to 0 sessions", func() bool {
		st := env.getStatus(t)
		for _, n := range st.Nodes {
			if n.ID == "sfu-a" && n.SessionCount == 0 {
				return true
			}
		}
		return false
	})
	_ = bob
}

func TestDrainAutoPreservesPerSessionTransport(t *testing.T) {
	env := startShowcaseEnv(t)
	quicPeer := joinTestPeer(t, env, "quic-u", "QUIC User", "sfu-a", "quic")
	wssPeer := joinTestPeer(t, env, "wss-u", "WSS User", "sfu-a", "wss")

	env.postJSON(t, "/drain", map[string]any{"node": "sfu-a"})
	waitUntil(t, 5*time.Second, "sfu-a drained preserving per-session transport", func() bool {
		st := env.getStatus(t)
		qs, qOK := findSession(st, quicPeer.sessionID())
		ws, wOK := findSession(st, wssPeer.sessionID())
		return qOK && wOK && qs.Node == "sfu-b" && qs.Transport == "quic" &&
			ws.Node == "sfu-b" && ws.Transport == "wss"
	})
}

func TestSpeakerRoleCanPublishAndLeaveCleansReplicatedTracks(t *testing.T) {
	env := startShowcaseEnv(t)
	tok, _ := json.Marshal(map[string]any{"user_id": "spk", "name": "Speaker", "roles": []string{"speaker"}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peer := &testPeer{}
	cli := piccolo.NewClient(piccolo.ClientConfig{
		URL: env.hub.Node("sfu-a").Addr(), CallCID: defaultCallCID,
		Codecs:          []piccolopb.CodecId{piccolopb.CodecId_CODEC_ID_OPUS},
		IncludeMetadata: true,
		Connector:       piccolo.DefaultConnector{TLS: env.ca.ClientTLSConfig("localhost"), WSPath: wsSignalPath, Transport: piccolo.TransportQUIC},
		Tokens:          piccolo.StaticToken(tok),
		Listener:        peer,
	})
	peer.client = cli
	if err := cli.Join(ctx); err != nil {
		t.Fatalf("speaker join: %v", err)
	}
	waitUntil(t, 3*time.Second, "speaker attached with can_publish_audio=true", func() bool {
		s, ok := findSession(env.getStatus(t), peer.sessionID())
		return ok && s.CanPublishAudio
	})
	track := &piccolopb.Track{
		TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
		Encodings: []*piccolopb.Encoding{{Codec: piccolopb.CodecId_CODEC_ID_OPUS, PayloadType: quicmedia.DefaultPayloadType, ClockRate: audioSampleRate, Channels: audioChannels}},
		Layers:    []*piccolopb.Layer{{Ssrc: 0x51520001}},
	}
	if err := cli.Publish(ctx, []*piccolopb.Track{track}); err != nil {
		t.Fatalf("speaker publish: %v", err)
	}
	waitUntil(t, 3*time.Second, "speaker track visible in status", func() bool {
		s, ok := findSession(env.getStatus(t), peer.sessionID())
		return ok && len(s.PublishedTracks) == 1
	})
	if err := (LocalStreamReplicator{}).PrewarmNode(ctx, env.hub, "sfu-b"); err != nil {
		t.Fatalf("prewarm sfu-b: %v", err)
	}
	key := peer.sessionID() + ":1"
	env.hub.mu.Lock()
	_, replicated := env.hub.nodes["sfu-b"].replicatedTracks[key]
	env.hub.mu.Unlock()
	if !replicated {
		t.Fatalf("expected %s to be replicated on sfu-b", key)
	}
	_ = cli.Leave(ctx, nil)
	waitUntil(t, 3*time.Second, "replicated track removed on leave", func() bool {
		env.hub.mu.Lock()
		defer env.hub.mu.Unlock()
		_, exists := env.hub.nodes["sfu-b"].replicatedTracks[key]
		return !exists
	})
}

func TestMetricsPingEchoesOnlyToSenderAndStatusTracksMediaCounters(t *testing.T) {
	env := startShowcaseEnv(t)
	alice := joinTestPeer(t, env, "alice", "Alice", "sfu-a", "quic")
	bob := joinTestPeer(t, env, "bob", "Bob", "sfu-a", "wss")

	pingPayload := []byte(`{"seq":42,"t":123.5}`)
	if !alice.client.SendUnreliableEvent("metrics.ping", pingPayload) {
		t.Fatal("SendUnreliableEvent metrics.ping returned false")
	}

	waitUntil(t, 3*time.Second, "alice received metrics.pong", func() bool {
		alice.mu.Lock()
		defer alice.mu.Unlock()
		for _, ev := range alice.customs {
			if ev.Name == "metrics.pong" && bytes.Equal(ev.Data, pingPayload) {
				return true
			}
		}
		return false
	})
	bob.mu.Lock()
	for _, ev := range bob.customs {
		if ev.Name == "metrics.ping" || ev.Name == "metrics.pong" {
			bob.mu.Unlock()
			t.Fatalf("bob unexpectedly received %s", ev.Name)
		}
	}
	bob.mu.Unlock()

	// Wait for Aria's live Opus RTP to be forwarded to alice and counted in /status.
	waitUntil(t, 3*time.Second, "status reports non-zero rx_bytes/rx_packets and aria tx/jitter", func() bool {
		st := env.getStatus(t)
		a, aOK := findSession(st, alice.sessionID())
		aria, ariaOK := findSession(st, env.aria.SessionID())
		return aOK && ariaOK && a.RxPackets >= 5 && a.RxBytes > 100 && aria.TxPackets >= 5 && aria.TxBytes > 100 && aria.UplinkJitterMs >= 0
	})
}

func TestDropEndpointCutsTransportAndClientResumesSession(t *testing.T) {
	env := startShowcaseEnv(t)
	peer := joinTestPeer(t, env, "drop-u", "Drop User", "sfu-a", "wss")
	sid := peer.sessionID()
	st0, ok := findSession(env.getStatus(t), sid)
	if !ok {
		t.Fatalf("missing session %s", sid)
	}
	gen0 := st0.Generation

	env.postJSON(t, "/drop", map[string]any{"session_id": sid})
	waitUntil(t, 5*time.Second, "session resumed with incremented generation after /drop", func() bool {
		s, ok := findSession(env.getStatus(t), sid)
		return ok && s.Generation > gen0
	})
	before := peer.rtpCount.Load()
	waitUntil(t, 3*time.Second, "RTP continues flowing after /drop resume", func() bool {
		return peer.rtpCount.Load() >= before+3
	})
}

func TestModeratorMuteRespectsParticipantChoice(t *testing.T) {
	env := startShowcaseEnv(t)
	peer := joinTestPeer(t, env, "mod-u", "Mod User", "sfu-a", "quic")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	publish := func(muted bool) {
		t.Helper()
		if err := peer.client.Publish(ctx, []*piccolopb.Track{{
			TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Muted: muted,
			Encodings: []*piccolopb.Encoding{{Codec: piccolopb.CodecId_CODEC_ID_OPUS, PayloadType: quicmedia.DefaultPayloadType, ClockRate: audioSampleRate, Channels: audioChannels}},
			Layers:    []*piccolopb.Layer{{Ssrc: 0x51520077}},
		}}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	expect := func(desc string, muted, byModerator bool) {
		t.Helper()
		waitUntil(t, 3*time.Second, desc, func() bool {
			s, ok := findSession(env.getStatus(t), peer.sessionID())
			return ok && len(s.PublishedTracks) == 1 && s.Muted == muted && s.PublishedTracks[0].Muted == muted && s.ModeratorMuted == byModerator
		})
	}
	moderate := func(action string) {
		env.postJSON(t, "/moderate", map[string]any{"session_id": peer.sessionID(), "action": action})
	}

	publish(false)
	expect("live", false, false)
	publish(true)
	expect("self-muted is visible to others", true, false)
	moderate("mute")
	expect("moderator-muted", true, true)
	moderate("unmute")
	expect("lifting keeps the participant's own mute", true, false)
	moderate("mute")
	expect("moderator-muted again", true, true)
	publish(false)
	expect("participant unmutes themselves", false, false)
}

func TestDisconnectedSessionIsNotConnectedAndIsReaped(t *testing.T) {
	env := startShowcaseEnv(t)
	peer := joinTestPeer(t, env, "gone-u", "Gone User", "sfu-a", "wss")
	sid := peer.sessionID()
	if s, ok := findSession(env.getStatus(t), sid); !ok || !s.Connected {
		t.Fatalf("attached session should be connected: ok=%v %+v", ok, s)
	}

	env.hub.mu.Lock()
	sess := env.hub.sessions[sid]
	sess.conn, sess.detachedAt = nil, time.Now()
	env.hub.mu.Unlock()
	if s, ok := findSession(env.getStatus(t), sid); !ok || s.Connected {
		t.Fatalf("detached session should be resumable but not connected: ok=%v %+v", ok, s)
	}

	env.hub.mu.Lock()
	sess.detachedAt = time.Now().Add(-(resumeTTLSeconds + 1) * time.Second)
	env.hub.mu.Unlock()
	waitUntil(t, 3*time.Second, "expired session reaped", func() bool {
		_, ok := findSession(env.getStatus(t), sid)
		return !ok
	})
}

// freezableProxy relays TCP and UDP to a node until frozen, then swallows everything
// without closing a socket: what a phone that dies or leaves Wi-Fi looks like.
type freezableProxy struct {
	addr   string
	frozen atomic.Bool
}

func startFreezableProxy(t *testing.T, target string) *freezableProxy {
	t.Helper()
	tcpLn, udpLn, addr, err := listenDualStackPort("127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	upstream, err := net.Dial("udp", target)
	if err != nil {
		t.Fatalf("proxy dial udp: %v", err)
	}
	p := &freezableProxy{addr: addr}
	t.Cleanup(func() { _, _, _ = tcpLn.Close(), udpLn.Close(), upstream.Close() })

	var client atomic.Pointer[net.UDPAddr]
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := udpLn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			client.Store(from)
			if !p.frozen.Load() {
				_, _ = upstream.Write(buf[:n])
			}
		}
	}()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, err := upstream.Read(buf)
			if err != nil {
				return
			}
			if to := client.Load(); to != nil && !p.frozen.Load() {
				_, _ = udpLn.WriteToUDP(buf[:n], to)
			}
		}
	}()

	relay := func(dst, src net.Conn) {
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if p.frozen.Load() {
				if err != nil {
					return
				}
				continue
			}
			if err != nil {
				_ = dst.Close()
				return
			}
			_, _ = dst.Write(buf[:n])
		}
	}
	go func() {
		for {
			c, err := tcpLn.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				_ = c.Close()
				continue
			}
			t.Cleanup(func() { _, _ = c.Close(), up.Close() })
			go relay(up, c)
			go relay(c, up)
		}
	}()
	return p
}

func TestVanishedPeerIsDisconnectedWithinSeconds(t *testing.T) {
	for _, transport := range []string{"quic", "tcp", "wss"} {
		t.Run(transport, func(t *testing.T) {
			t.Parallel()
			env := startShowcaseEnv(t)
			proxy := startFreezableProxy(t, env.hub.Node("sfu-a").Addr())
			peer := joinTestPeerAt(t, env, "vanish-u", "Vanishing User", proxy.addr, transport, nil)
			sid := peer.sessionID()
			if transport == "tcp" { // report stats every second, as SDK calls do
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					for seq := uint64(1); ; seq++ {
						_ = peer.client.SendStats(quicmedia.StatsReport{Seq: seq})
						select {
						case <-stop:
							return
						case <-time.After(time.Second):
						}
					}
				}()
			}

			// A healthy but idle peer must outlive the timeout.
			time.Sleep(peerTimeout + 2*time.Second)
			s, ok := findSession(env.getStatus(t), sid)
			if !ok || !s.Connected || s.Generation != 1 || s.Transport != transport {
				t.Fatalf("idle peer should still be on its first link: ok=%v %+v", ok, s)
			}

			proxy.frozen.Store(true)
			start := time.Now()
			waitUntil(t, peerTimeout+3*time.Second, "vanished peer marked disconnected", func() bool {
				s, ok := findSession(env.getStatus(t), sid)
				return !ok || !s.Connected
			})
			t.Logf("%s noticed after %v", transport, time.Since(start).Round(100*time.Millisecond))
		})
	}
}

func TestResumeTokenOutlivesLongCalls(t *testing.T) {
	env := startShowcaseEnv(t)
	exp, err := strconv.ParseInt(strings.Split(string(env.hub.issueResumeToken("s")), "|")[1], 10, 64)
	if err != nil || time.Until(time.Unix(exp, 0)) < time.Hour {
		t.Fatalf("resume token must stay valid for the whole call, exp=%v err=%v", time.Unix(exp, 0), err)
	}
}

func TestShowcaseSFUMediaREDMeteringRTXAndNACKRouting(t *testing.T) {
	newTunnel := func(t *testing.T) (*quicmedia.Conn, *[][]byte, *sync.Mutex) {
		t.Helper()
		var mu sync.Mutex
		var frames [][]byte
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		mc := quicmedia.NewTunnelConn(ctx, func(frame []byte) bool {
			mu.Lock()
			frames = append(frames, append([]byte(nil), frame...))
			mu.Unlock()
			return true
		})
		t.Cleanup(mc.Close)
		return mc, &frames, &mu
	}

	hub := &Hub{
		stopCh:   make(chan struct{}),
		sessions: make(map[string]*Session),
	}
	defer close(hub.stopCh)
	pubMC, pubFrames, pubMu := newTunnel(t)
	sub1MC, sub1Frames, sub1Mu := newTunnel(t)
	sub2MC, sub2Frames, sub2Mu := newTunnel(t)

	const (
		pubPrimarySSRC uint32 = 0x11110001
		pubRTXSSRC     uint32 = 0x11110002
		sub1InSSRC     uint32 = 0x22220001
		sub1InRTXSSRC  uint32 = 0x22220002
		sub2InSSRC     uint32 = 0x33330001
	)

	pub := &Session{
		sessionID:     "pub",
		participantID: 1,
		conn:          &activeConn{id: 1, mc: pubMC},
		tracks: []*piccolopb.Track{{
			TrackId:   1,
			TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
			Encodings: []*piccolopb.Encoding{{
				Codec:          piccolopb.CodecId_CODEC_ID_OPUS,
				PayloadType:    quicmedia.DefaultPayloadType,
				RedPayloadType: quicmedia.REDPayloadType,
				RtxPayloadType: quicmedia.RTXPayloadType,
			}},
			Layers: []*piccolopb.Layer{{Ssrc: pubPrimarySSRC, RtxSsrc: pubRTXSSRC}},
		}},
		inbound: make(map[uint32]*piccolopb.InboundTrack),
	}
	sub1 := &Session{
		sessionID:     "sub1",
		participantID: 2,
		conn:          &activeConn{id: 2, mc: sub1MC},
		inbound: map[uint32]*piccolopb.InboundTrack{
			1: {ReceiverId: 1, ParticipantId: 1, TrackId: 1, Ssrc: sub1InSSRC, RtxSsrc: sub1InRTXSSRC},
		},
	}
	sub2 := &Session{
		sessionID:     "sub2",
		participantID: 3,
		conn:          &activeConn{id: 3, mc: sub2MC},
		inbound: map[uint32]*piccolopb.InboundTrack{
			1: {ReceiverId: 1, ParticipantId: 1, TrackId: 1, Ssrc: sub2InSSRC, RtxSsrc: 0},
		},
	}
	hub.sessions[pub.sessionID] = pub
	hub.sessions[sub1.sessionID] = sub1
	hub.sessions[sub2.sessionID] = sub2

	pubSink := &sessionMediaSink{hub: hub, sess: pub, connID: 1}
	sub1Sink := &sessionMediaSink{hub: hub, sess: sub1, connID: 2}
	sub2Sink := &sessionMediaSink{hub: hub, sess: sub2, connID: 3}

	// 1. RED level metering: encode a loud sine wave into Opus and wrap in RFC 2198 RED.
	enc, err := gopus.NewEncoder(gopus.EncoderConfig{SampleRate: audioSampleRate, Channels: audioChannels, Application: gopus.ApplicationAudio})
	if err != nil {
		t.Fatalf("gopus.NewEncoder: %v", err)
	}
	pcm := make([]float32, audioFrameSamples)
	for i := range pcm {
		pcm[i] = float32(0.5 * math.Sin(2*math.Pi*440*float64(i)/audioSampleRate))
	}
	opusBuf := make([]byte, 512)
	opusN, err := enc.Encode(pcm, opusBuf)
	if err != nil || opusN == 0 {
		t.Fatalf("enc.Encode failed: n=%d err=%v", opusN, err)
	}
	opusFrame := opusBuf[:opusN]

	var redBuf [quicmedia.MaxRTPDatagram]byte
	redPkt, ok := quicmedia.PackREDInto(
		redBuf[:0],
		quicmedia.REDPayloadType,
		quicmedia.DefaultPayloadType,
		false,
		10,
		9600,
		pubPrimarySSRC,
		9600-960,
		opusFrame,
		opusFrame,
	)
	if !ok {
		t.Fatal("PackREDInto failed")
	}
	pubSink.OnRTP(redPkt)

	waitUntil(t, time.Second, "nonzero RED audio level and timestamp", func() bool {
		return pub.audioLevel.Load() != 0 && pub.lastAudioNs.Load() != 0
	})

	// 2. RTX forwarding without corrupting primary uplinkDedup.
	var rtxBuf [quicmedia.MaxRTPDatagram]byte
	rtxPkt, ok := quicmedia.PackRTXInto(rtxBuf[:0], quicmedia.RTXPayloadType, false, 10, 9600, pubRTXSSRC, 9, opusFrame)
	if !ok {
		t.Fatal("PackRTXInto failed")
	}
	pubSink.OnRTP(rtxPkt)

	sub1Mu.Lock()
	if len(*sub1Frames) != 2 {
		sub1Mu.Unlock()
		t.Fatalf("expected sub1 to receive primary RED + RTX (2 frames), got %d", len(*sub1Frames))
	}
	rtxOut := (*sub1Frames)[1]
	sub1Mu.Unlock()
	if rtxOut[0] != quicmedia.FlowRTP {
		t.Fatalf("expected FlowRTP prefix on RTX, got %d", rtxOut[0])
	}
	gotSSRC := uint32(rtxOut[9])<<24 | uint32(rtxOut[10])<<16 | uint32(rtxOut[11])<<8 | uint32(rtxOut[12])
	if gotSSRC != sub1InRTXSSRC {
		t.Fatalf("expected sub1 RTX SSRC 0x%x, got 0x%x", sub1InRTXSSRC, gotSSRC)
	}

	// sub2 has RtxSsrc=0 so it must only receive the primary RED packet, not RTX.
	sub2Mu.Lock()
	if len(*sub2Frames) != 1 {
		sub2Mu.Unlock()
		t.Fatalf("expected sub2 (RtxSsrc=0) to receive only primary (1 frame), got %d", len(*sub2Frames))
	}
	sub2Mu.Unlock()

	// Duplicate primary seq=10 must still be deduped; fresh primary seq=11 must pass.
	beforeDup := hub.uplinkDupsDeduped.Load()
	pubSink.OnRTP(redPkt)
	if hub.uplinkDupsDeduped.Load() != beforeDup+1 {
		t.Fatal("expected duplicate primary seq=10 to be deduped")
	}
	red11, ok := quicmedia.PackREDInto(
		redBuf[:0],
		quicmedia.REDPayloadType,
		quicmedia.DefaultPayloadType,
		false,
		11,
		10560,
		pubPrimarySSRC,
		9600,
		opusFrame,
		opusFrame,
	)
	if !ok {
		t.Fatal("PackREDInto seq=11 failed")
	}
	pubSink.OnRTP(red11)
	sub2Mu.Lock()
	if len(*sub2Frames) != 2 {
		sub2Mu.Unlock()
		t.Fatalf("expected primary seq=11 to be forwarded to sub2 (2 frames), got %d", len(*sub2Frames))
	}
	sub2Mu.Unlock()

	// 3a. NACK routing via subscriber inbound mapping (sub1InSSRC -> pubPrimarySSRC).
	sub1Sink.OnRTCP([]rtcp.Packet{
		&rtcp.TransportLayerNack{
			SenderSSRC: 0xaaaa0001,
			MediaSSRC:  sub1InSSRC,
			Nacks:      []rtcp.NackPair{{PacketID: 9}},
		},
	})
	// 3b. NACK routing via direct publisher primary SSRC match.
	sub2Sink.OnRTCP([]rtcp.Packet{
		&rtcp.TransportLayerNack{
			SenderSSRC: 0xbbbb0001,
			MediaSSRC:  pubPrimarySSRC,
			Nacks:      []rtcp.NackPair{{PacketID: 10}},
		},
	})

	pubMu.Lock()
	gotPub := append([][]byte(nil), (*pubFrames)...)
	pubMu.Unlock()
	if len(gotPub) != 2 {
		t.Fatalf("expected 2 forwarded RTCP NACK frames on publisher, got %d", len(gotPub))
	}
	for i, want := range []struct {
		sender uint32
		pid    uint16
	}{
		{0xaaaa0001, 9},
		{0xbbbb0001, 10},
	} {
		if gotPub[i][0] != quicmedia.FlowRTCP {
			t.Fatalf("frame %d expected FlowRTCP, got %d", i, gotPub[i][0])
		}
		pkts, err := quicmedia.ParseCompound(gotPub[i][1:])
		if err != nil {
			t.Fatalf("frame %d ParseCompound: %v", i, err)
		}
		if len(pkts) != 2 {
			t.Fatalf("frame %d expected RR+NACK compound (2 pkts), got %d", i, len(pkts))
		}
		nack, ok := pkts[1].(*rtcp.TransportLayerNack)
		if !ok {
			t.Fatalf("frame %d expected TransportLayerNack, got %T", i, pkts[1])
		}
		if nack.MediaSSRC != pubPrimarySSRC || nack.SenderSSRC != want.sender || len(nack.Nacks) != 1 || nack.Nacks[0].PacketID != want.pid {
			t.Fatalf("frame %d unexpected NACK: %+v", i, nack)
		}
	}

	// 3c. ReceiverReport forwarding rewrites report block SSRC (sub1InSSRC -> pubPrimarySSRC).
	sub1Sink.OnRTCP([]rtcp.Packet{
		&rtcp.ReceiverReport{
			SSRC:    0xcccc0001,
			Reports: []rtcp.ReceptionReport{{SSRC: sub1InSSRC, FractionLost: 25}},
		},
	})
	pubMu.Lock()
	gotAll := append([][]byte(nil), (*pubFrames)...)
	pubMu.Unlock()
	if len(gotAll) != 3 {
		t.Fatalf("expected 3 forwarded RTCP frames (2 NACK + 1 RR), got %d", len(gotAll))
	}
	rrPkts, err := quicmedia.ParseCompound(gotAll[2][1:])
	if err != nil {
		t.Fatalf("RR ParseCompound: %v", err)
	}
	rr, ok := rrPkts[0].(*rtcp.ReceiverReport)
	if !ok || len(rr.Reports) != 1 || rr.Reports[0].SSRC != pubPrimarySSRC || rr.Reports[0].FractionLost != 25 {
		t.Fatalf("unexpected forwarded RR: %+v", rrPkts)
	}

	// 3d. SenderReport forwarding rewrites publisher SSRC to each subscriber's inbound SSRC.
	sub1Mu.Lock()
	beforeSub1 := len(*sub1Frames)
	sub1Mu.Unlock()
	sub2Mu.Lock()
	beforeSub2 := len(*sub2Frames)
	sub2Mu.Unlock()
	pubSink.OnRTCP([]rtcp.Packet{
		&rtcp.SenderReport{
			SSRC:        pubPrimarySSRC,
			NTPTime:     0x123456789abcdef0,
			RTPTime:     96000,
			PacketCount: 100,
			OctetCount:  6400,
		},
	})
	for _, tc := range []struct {
		name     string
		frames   *[][]byte
		mu       *sync.Mutex
		before   int
		wantSSRC uint32
	}{
		{"sub1", sub1Frames, sub1Mu, beforeSub1, sub1InSSRC},
		{"sub2", sub2Frames, sub2Mu, beforeSub2, sub2InSSRC},
	} {
		tc.mu.Lock()
		got := append([][]byte(nil), (*tc.frames)[tc.before:]...)
		tc.mu.Unlock()
		if len(got) != 1 || got[0][0] != quicmedia.FlowRTCP {
			t.Fatalf("%s expected 1 forwarded SR RTCP frame, got %d", tc.name, len(got))
		}
		srPkts, err := quicmedia.ParseCompound(got[0][1:])
		if err != nil || len(srPkts) != 1 {
			t.Fatalf("%s SR ParseCompound: pkts=%d err=%v", tc.name, len(srPkts), err)
		}
		sr, ok := srPkts[0].(*rtcp.SenderReport)
		if !ok || sr.SSRC != tc.wantSSRC || sr.NTPTime != 0x123456789abcdef0 || sr.RTPTime != 96000 || sr.PacketCount != 100 || sr.OctetCount != 6400 {
			t.Fatalf("%s unexpected forwarded SR: %+v", tc.name, srPkts[0])
		}
	}
}

func TestNewDevCAExtraHosts(t *testing.T) {
	ca, err := newDevCA("10.0.0.2", "sfu.local", " ")
	if err != nil {
		t.Fatalf("newDevCA: %v", err)
	}
	leaf := ca.serverCert.Leaf
	if leaf == nil {
		t.Fatal("expected parsed leaf cert")
	}
	foundIP := false
	for _, ip := range leaf.IPAddresses {
		if ip.String() == "10.0.0.2" {
			foundIP = true
		}
	}
	foundDNS := false
	for _, name := range leaf.DNSNames {
		if name == "sfu.local" {
			foundDNS = true
		}
	}
	if !foundIP || !foundDNS {
		t.Fatalf("expected extra SANs 10.0.0.2 and sfu.local, got ips=%v dns=%v", leaf.IPAddresses, leaf.DNSNames)
	}
}

func TestUnknownSSRCDoesNotConsumePrimarySequence(t *testing.T) {
	pub := &Session{conn: &activeConn{id: 1}, tracks: []*piccolopb.Track{{
		TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Layers: []*piccolopb.Layer{{Ssrc: 7}},
	}}}
	sink := sessionMediaSink{hub: &Hub{}, sess: pub, connID: 1}
	pkt := []byte{0x80, 99, 0, 1, 0, 0, 0, 1, 0, 0, 0, 8, 1}
	sink.OnRTP(pkt)
	if pub.txPackets.Load() != 0 {
		t.Fatal("accepted unknown SSRC for a bound track")
	}
	pkt[11] = 7
	sink.OnRTP(pkt)
	if pub.txPackets.Load() != 1 {
		t.Fatal("lost the matching packet")
	}
}

func TestControlRejectsInvalidPosts(t *testing.T) {
	h := &Hub{}
	handler := newControlHandler(h, nil)
	const body = `{"level":"poor"}`
	for _, tc := range []struct {
		origin, mediaType, data string
		status                  int
	}{
		{"https://other.invalid", "application/json", body, 403},
		{"", "text/plain", body, 415},
		{"", "application/json", body + "{}", 400},
		{"", "application/json", body + strings.Repeat(" ", 65536), 413},
		{"", "application/json", "null", 400},
	} {
		req := httptest.NewRequest("POST", "/quality", strings.NewReader(tc.data))
		if tc.origin != "" {
			req.Header.Set("Origin", tc.origin)
		}
		req.Header.Set("Content-Type", tc.mediaType)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status || h.qualityOverride != "" {
			t.Errorf("got %d, want %d with unchanged quality", w.Code, tc.status)
		}
	}
	// Same-scheme, same-host Origins (including default ports) are accepted.
	for _, origin := range []string{"https://sfu.local", "https://sfu.local:443"} {
		req := httptest.NewRequest("POST", "https://sfu.local/quality", strings.NewReader(`{"level":""}`))
		req.Header.Set("Origin", origin)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("origin %s: got %d, want 200", origin, w.Code)
		}
	}
	reqMismatch := httptest.NewRequest("POST", "https://sfu.local/quality", strings.NewReader(`{"level":""}`))
	reqMismatch.Header.Set("Origin", "http://sfu.local")
	reqMismatch.Header.Set("Content-Type", "application/json")
	wMismatch := httptest.NewRecorder()
	handler.ServeHTTP(wMismatch, reqMismatch)
	if wMismatch.Code != http.StatusForbidden {
		t.Errorf("http origin on https request: got %d, want 403", wMismatch.Code)
	}
}

func TestWebSocketRejectsCrossOriginUpgrade(t *testing.T) {
	env := startShowcaseEnv(t)
	client := http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{TLSClientConfig: env.ca.ClientTLSConfig("localhost")}}
	req, err := http.NewRequest("GET", "https://"+env.hub.Node("sfu-a").Addr()+wsSignalPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	req.Header.Set("Origin", "https://other.invalid")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin upgrade returned %s", resp.Status)
	}
}

func TestMatchTrackPrimaryBeforeRTXAndExactSR(t *testing.T) {
	t1 := &piccolopb.Track{
		TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
		Layers: []*piccolopb.Layer{{Ssrc: 100, RtxSsrc: 200}},
	}
	t2 := &piccolopb.Track{
		TrackId: 2, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO,
		Layers: []*piccolopb.Layer{{Ssrc: 200, RtxSsrc: 300}},
	}
	tr, isRTX, isUnbound := matchTrack([]*piccolopb.Track{t1, t2}, nil, 200)
	if tr != t2 || isRTX || isUnbound {
		t.Fatalf("expected primary track 2, got tr=%v isRTX=%v isUnbound=%v", tr, isRTX, isUnbound)
	}
	if matchExactPrimaryTrack([]*piccolopb.Track{t1}, nil, 200) != nil {
		t.Fatal("exact primary match must not match RTX SSRC")
	}
	if matchExactPrimaryTrack([]*piccolopb.Track{t1, t2}, nil, 200) != t2 {
		t.Fatal("exact primary match failed for SSRC 200")
	}
}

func TestJoinRejectsColonAndOversizedTrackLimits(t *testing.T) {
	h, err := NewHub("default:limits", "", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	node := &SFUNode{id: "sfu-a", epoch: 1, hub: h, replicatedTracks: make(map[string]uint32)}
	ac := &activeConn{id: 1, node: node, transport: "quic", writeCh: make(chan []byte, 4), doneCh: make(chan struct{})}

	_, code := h.handleAttach(node, ac, &piccolopb.Attach{
		Generation: 1,
		Mode:       &piccolopb.Attach_Join{Join: &piccolopb.Join{UnifiedSessionId: "bad:id"}},
	})
	if code != piccolopb.CloseCode_CLOSE_CODE_INVALID {
		t.Fatalf("expected CLOSE_CODE_INVALID for colon in UnifiedSessionId, got %v", code)
	}

	_, code = h.handleAttach(node, ac, &piccolopb.Attach{
		Generation: 1,
		ActiveTracks: &piccolopb.TrackList{Tracks: []*piccolopb.Track{{
			TrackId: 1,
			Layers:  make([]*piccolopb.Layer, maxTrackLayers+1),
		}}},
		Mode: &piccolopb.Attach_Join{Join: &piccolopb.Join{UnifiedSessionId: "ok"}},
	})
	if code != piccolopb.CloseCode_CLOSE_CODE_INVALID {
		t.Fatalf("expected CLOSE_CODE_INVALID for too many layers, got %v", code)
	}
}

func TestCallStateSnapshotChunksOversizedPayload(t *testing.T) {
	h, err := NewHub("default:chunks", "", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	bigCustom := []byte(strings.Repeat("x", 30*1024))
	for i := range 3 {
		sid := fmt.Sprintf("s-%d", i)
		h.sessions[sid] = &Session{
			sessionID:     sid,
			participantID: uint32(i + 1),
			userID:        sid,
			custom:        bigCustom,
		}
	}
	chunks := h.buildCallStateChunksLocked(1, 1)
	if len(chunks) < 2 {
		t.Fatalf("expected chunked snapshot, got %d chunk(s)", len(chunks))
	}
	for i, ch := range chunks {
		if ch.ChunkIndex != uint32(i) {
			t.Fatalf("chunk %d has index %d", i, ch.ChunkIndex)
		}
		if ch.MoreChunks != (i < len(chunks)-1) {
			t.Fatalf("chunk %d has MoreChunks=%v", i, ch.MoreChunks)
		}
		if sz := piccolo.TypedFrameSize(ch); sz > piccolo.MaxMessageBytes {
			t.Fatalf("chunk %d exceeds MaxMessageBytes: %d", i, sz)
		}
	}
}

func TestDedupLRUEvictionAndNACKIsolationAndUnboundBinding(t *testing.T) {
	h := &Hub{sessions: make(map[string]*Session), stopCh: make(chan struct{})}
	defer func() {
		close(h.stopCh)
		h.wg.Wait()
	}()
	pub := &Session{
		sessionID: "pub", participantID: 1, conn: &activeConn{id: 1, mc: quicmedia.NewTunnelConn(context.Background(), func([]byte) bool { return true })},
		tracks: []*piccolopb.Track{{TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO}},
	}
	sub1 := &Session{
		sessionID: "sub1", participantID: 2, conn: &activeConn{id: 2},
		inbound: map[uint32]*piccolopb.InboundTrack{1: {ReceiverId: 1, ParticipantId: 1, TrackId: 1, Ssrc: 9001}},
	}
	sub2 := &Session{
		sessionID: "sub2", participantID: 3, conn: &activeConn{id: 3},
		inbound: map[uint32]*piccolopb.InboundTrack{1: {ReceiverId: 1, ParticipantId: 1, TrackId: 1, Ssrc: 9001}},
	}
	h.sessions["pub"], h.sessions["sub1"], h.sessions["sub2"] = pub, sub1, sub2

	// Unbound audio ingress binds observed SSRC 777 without mutating track layers.
	// RTX payload type packets must not claim initial binding.
	pubSink := sessionMediaSink{hub: h, sess: pub, connID: 1}
	rtxPkt := make([]byte, quicmedia.MinRTP+3)
	rtxPkt[0], rtxPkt[1] = 0x80, quicmedia.RTXPayloadType
	binary.BigEndian.PutUint16(rtxPkt[2:4], 1)
	binary.BigEndian.PutUint32(rtxPkt[8:12], 666)
	pubSink.OnRTP(rtxPkt)
	if pub.inferredIngressSSRC[1] != 0 {
		t.Fatalf("RTX PT packet must not bind unbound audio track, got %d", pub.inferredIngressSSRC[1])
	}
	pkt := make([]byte, quicmedia.MinRTP+3)
	pkt[0], pkt[1] = 0x80, 111
	binary.BigEndian.PutUint16(pkt[2:4], 1)
	binary.BigEndian.PutUint32(pkt[8:12], 777)
	pubSink.OnRTP(pkt)
	if pub.inferredIngressSSRC[1] != 777 {
		t.Fatalf("expected unbound audio track to infer SSRC 777, got %d", pub.inferredIngressSSRC[1])
	}
	if len(pub.tracks[0].Layers) != 0 {
		t.Fatalf("expected track layers to remain unmutated, got %v", pub.tracks[0].Layers)
	}

	// Verify LRU eviction retains recently used SSRC 100 while evicting oldest unused SSRC 101.
	// Bind SSRCs 100..164 onto pub2 so every packet passes matchTrack.
	layers := make([]*piccolopb.Layer, 0, 65)
	for ssrc := uint32(100); ssrc <= 164; ssrc++ {
		layers = append(layers, &piccolopb.Layer{Ssrc: ssrc})
	}
	pub2 := &Session{
		sessionID: "pub2", participantID: 4, conn: &activeConn{id: 4},
		tracks: []*piccolopb.Track{{TrackId: 1, TrackType: piccolopb.TrackType_TRACK_TYPE_AUDIO, Layers: layers}},
	}
	pub2Sink := sessionMediaSink{hub: h, sess: pub2, connID: 4}
	for ssrc := uint32(100); ssrc < 164; ssrc++ {
		binary.BigEndian.PutUint32(pkt[8:12], ssrc)
		pub2Sink.OnRTP(pkt)
	}
	// Refresh 100 with a newer seq before inserting 164.
	binary.BigEndian.PutUint16(pkt[2:4], 2)
	binary.BigEndian.PutUint32(pkt[8:12], 100)
	pub2Sink.OnRTP(pkt)
	binary.BigEndian.PutUint16(pkt[2:4], 1)
	binary.BigEndian.PutUint32(pkt[8:12], 164)
	pub2Sink.OnRTP(pkt)
	if _, ok := pub2.dedup[100]; !ok {
		t.Fatal("expected recently used SSRC 100 to survive LRU eviction")
	}
	if _, ok := pub2.dedup[101]; ok {
		t.Fatal("expected least recently used SSRC 101 to be evicted")
	}

	// NACK coalescing is isolated per subscriber so sub1 does not suppress sub2.
	var forwarded int
	pub.conn.mc = quicmedia.NewTunnelConn(context.Background(), func(frame []byte) bool {
		if len(frame) > 0 && frame[0] == quicmedia.FlowRTCP {
			forwarded++
		}
		return true
	})
	nack := &rtcp.TransportLayerNack{SenderSSRC: 99, MediaSSRC: 9001, Nacks: []rtcp.NackPair{{PacketID: 42}}}
	(&sessionMediaSink{hub: h, sess: sub1, connID: 2}).OnRTCP([]rtcp.Packet{nack})
	(&sessionMediaSink{hub: h, sess: sub2, connID: 3}).OnRTCP([]rtcp.Packet{nack})
	if forwarded != 2 {
		t.Fatalf("expected 2 forwarded NACKs (one per subscriber), got %d", forwarded)
	}
}

func TestEmitTelemetryTickKeepsActiveTCPLinkAliveWithoutStats(t *testing.T) {
	h := &Hub{
		callCID:  "test:tcp-live",
		sessions: make(map[string]*Session),
	}
	var lastRead atomic.Int64
	lastRead.Store(time.Now().UnixNano())
	ac := &activeConn{
		id:        1,
		transport: "tcp",
		writeCh:   make(chan []byte, 4),
		doneCh:    make(chan struct{}),
		lastRead:  &lastRead,
	}
	sess := &Session{
		sessionID:     "tcp-s1",
		participantID: 1,
		conn:          ac,
		lastStatsAt:   time.Now().Add(-10 * time.Second),
	}
	h.sessions[sess.sessionID] = sess
	h.emitTelemetryTick()
	h.mu.Lock()
	closed := ac.closed
	h.mu.Unlock()
	if closed {
		t.Fatal("expected active TCP session with recent read to stay open without QST1 stats")
	}
}
