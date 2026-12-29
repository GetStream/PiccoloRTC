package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolo"
	"github.com/GetStream/PiccoloRTC/go/quicmedia"
	"github.com/gobwas/ws"
	"github.com/quic-go/quic-go"
)

const (
	wsSignalPath     = "/signal/v2"
	handshakeTimeout = 5 * time.Second
	peerTimeout      = 4 * time.Second // a peer silent for this long has lost its link
	probeInterval    = time.Second
)

// nodeListener serves one micro-SFU node on a single host:port over QUIC UDP,
// TLS/TCP (ALPN "stream-sfu-v2"), and binary WSS (/signal/v2).
type nodeListener struct {
	node    *SFUNode
	addr    string
	tcpLn   net.Listener
	udpConn *net.UDPConn
	quicTr  *quic.Transport
	quicLn  *quic.Listener
	ca      *devCA

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
}

func startNodeListener(node *SFUNode, bindAddr string, ca *devCA) (*nodeListener, error) {
	tcpLn, udpConn, actualAddr, err := listenDualStackPort(bindAddr)
	if err != nil {
		return nil, fmt.Errorf("bind %s (%s): %w", node.id, bindAddr, err)
	}
	quicTr := &quic.Transport{Conn: udpConn}
	quicLn, err := quicTr.Listen(ca.ServerTLSConfig(piccolo.ALPN), &quic.Config{
		EnableDatagrams:       true,
		MaxIncomingUniStreams: piccolo.MaxIncomingUniStreams,
		MaxIdleTimeout:        peerTimeout,
		KeepAlivePeriod:       probeInterval,
	})
	if err != nil {
		_ = quicTr.Close()
		_ = udpConn.Close()
		_ = tcpLn.Close()
		return nil, fmt.Errorf("quic listen %s (%s): %w", node.id, actualAddr, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	nl := &nodeListener{
		node: node, addr: actualAddr, tcpLn: tcpLn, udpConn: udpConn,
		quicTr: quicTr, quicLn: quicLn, ca: ca, ctx: ctx, cancel: cancel,
	}
	nl.wg.Add(2)
	go nl.acceptQUIC()
	go nl.acceptTCP()
	return nl, nil
}

// listenDualStackPort binds TCP and UDP on the exact same port (including :0).
func listenDualStackPort(addr string) (net.Listener, *net.UDPConn, string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, nil, "", err
	}
	var lastErr error
	attempts := 1
	if port == "0" {
		attempts = 16
	}
	for range attempts {
		tcpLn, err := net.Listen("tcp", net.JoinHostPort(host, port))
		if err != nil {
			return nil, nil, "", err
		}
		ta := tcpLn.Addr().(*net.TCPAddr)
		udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: ta.IP, Port: ta.Port})
		if err == nil {
			return tcpLn, udpConn, ta.String(), nil
		}
		lastErr = err
		_ = tcpLn.Close()
	}
	return nil, nil, "", fmt.Errorf("allocate matching tcp/udp port: %w", lastErr)
}

func (nl *nodeListener) Addr() string { return nl.addr }

func (nl *nodeListener) Close() {
	nl.once.Do(func() {
		nl.cancel()
		_ = nl.quicLn.Close()
		_ = nl.quicTr.Close()
		_ = nl.udpConn.Close()
		_ = nl.tcpLn.Close()
		nl.wg.Wait()
	})
}

func (nl *nodeListener) acceptQUIC() {
	defer nl.wg.Done()
	for {
		qc, err := nl.quicLn.Accept(nl.ctx)
		if err != nil {
			if nl.ctx.Err() != nil {
				return
			}
			slog.Warn("quic accept error", "node", nl.node.id, "err", err)
			continue
		}
		nl.wg.Add(1)
		go func() { defer nl.wg.Done(); nl.serveQUIC(qc) }()
	}
}

func (nl *nodeListener) serveQUIC(qc *quic.Conn) {
	if !qc.ConnectionState().SupportsDatagrams.Remote {
		_ = qc.CloseWithError(1, "datagrams required")
		return
	}
	streamCtx, cancel := context.WithTimeout(nl.ctx, handshakeTimeout)
	stream, err := qc.AcceptStream(streamCtx)
	cancel()
	if err != nil {
		_ = qc.CloseWithError(1, "accept control stream failed")
		return
	}
	mc := quicmedia.NewConn(qc)
	defer func() { mc.Stop(); _ = qc.CloseWithError(0, "closed"); mc.Wait() }()
	fc := piccolo.NewQUICStreamConn(qc, stream, mc.EphemeralSender(), func() error {
		mc.Stop()
		return qc.CloseWithError(0, "closed")
	})
	nl.node.serveConn(nl.ctx, fc, mc, qc, "quic", nil)
}

func (nl *nodeListener) acceptTCP() {
	defer nl.wg.Done()
	for {
		raw, err := nl.tcpLn.Accept()
		if err != nil {
			if nl.ctx.Err() != nil {
				return
			}
			slog.Warn("tcp accept error", "node", nl.node.id, "err", err)
			continue
		}
		nl.wg.Add(1)
		go func() { defer nl.wg.Done(); nl.serveTCP(raw) }()
	}
}

func (nl *nodeListener) serveTCP(raw net.Conn) {
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	tlsConn := tls.Server(raw, nl.ca.ServerTLSConfig(piccolo.ALPN, "http/1.1"))
	hsCtx, cancel := context.WithTimeout(nl.ctx, handshakeTimeout)
	err := tlsConn.HandshakeContext(hsCtx)
	cancel()
	if err != nil {
		_ = raw.Close()
		return
	}
	if tlsConn.ConnectionState().NegotiatedProtocol == piccolo.ALPN {
		live := &livenessReliableConn{ReliableConn: piccolo.NewTCPConn(tlsConn)}
		live.lastRead.Store(time.Now().UnixNano())
		fc, mc := piccolo.WrapMediaTunnel(nl.ctx, live)
		defer func() { _ = fc.Close(); mc.Wait() }()
		nl.node.serveConn(nl.ctx, fc, mc, nil, "tcp", &live.lastRead)
		return
	}
	_ = tlsConn.SetDeadline(time.Now().Add(handshakeTimeout))
	// Studio validates the browser origin and opens a separate upstream connection.
	var originVal, hostVal string
	seenOrigin, seenHost := false, false
	u := ws.Upgrader{
		OnHeader: func(key, value []byte) error {
			k := string(key)
			if strings.EqualFold(k, "Origin") {
				if seenOrigin {
					return ws.RejectConnectionError(ws.RejectionStatus(http.StatusForbidden))
				}
				seenOrigin = true
				originVal = string(value)
			} else if strings.EqualFold(k, "Host") {
				if seenHost {
					return ws.RejectConnectionError(ws.RejectionStatus(http.StatusBadRequest))
				}
				seenHost = true
				hostVal = string(value)
			}
			return nil
		},
		OnBeforeUpgrade: func() (ws.HandshakeHeader, error) {
			if !seenOrigin {
				return nil, nil
			}
			parsed, err := url.Parse(originVal)
			if err != nil || !strings.EqualFold(parsed.Scheme, "https") || parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
				return nil, ws.RejectConnectionError(ws.RejectionStatus(http.StatusForbidden))
			}
			normOrigin, ok1 := normalizeHostPort(parsed.Host, "443")
			normHost, ok2 := normalizeHostPort(hostVal, "443")
			if !ok1 || !ok2 || normOrigin != normHost {
				return nil, ws.RejectConnectionError(ws.RejectionStatus(http.StatusForbidden))
			}
			return nil, nil
		},
		OnRequest: func(uri []byte) error {
			path, _, _ := strings.Cut(string(uri), "?")
			if path != wsSignalPath {
				return ws.RejectConnectionError(ws.RejectionStatus(http.StatusNotFound), ws.RejectionReason("not found"))
			}
			return nil
		},
	}
	if _, err := u.Upgrade(tlsConn); err != nil {
		_ = tlsConn.Close()
		return
	}
	_ = tlsConn.SetDeadline(time.Time{})
	live := &livenessConn{Conn: tlsConn}
	wsConn := piccolo.NewGobwasWSServerConn(live, nil)
	fc, mc := piccolo.WrapMediaTunnel(nl.ctx, wsConn)
	defer func() { _ = fc.Close(); mc.Wait() }()
	stop := make(chan struct{})
	defer close(stop)
	go live.probe(wsConn, stop)
	nl.node.serveConn(nl.ctx, fc, mc, nil, "wss", nil)
}

func normalizeHostPort(hostport, defaultPort string) (string, bool) {
	if hostport == "" || strings.ContainsAny(hostport, " /\\?#@") {
		return "", false
	}
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		if strings.HasPrefix(hostport, "[") && strings.HasSuffix(hostport, "]") {
			inner := hostport[1 : len(hostport)-1]
			if net.ParseIP(inner) == nil {
				return "", false
			}
			return "[" + strings.ToLower(inner) + "]", true
		}
		if strings.Contains(hostport, ":") {
			return "", false
		}
		return strings.ToLower(hostport), true
	}
	if host == "" || port == "" {
		return "", false
	}
	if port == defaultPort {
		if strings.Contains(host, ":") {
			return "[" + strings.ToLower(host) + "]", true
		}
		return strings.ToLower(host), true
	}
	if strings.Contains(host, ":") {
		return net.JoinHostPort(strings.ToLower(host), port), true
	}
	return strings.ToLower(host) + ":" + port, true
}

// livenessConn records when the peer was last heard from.
type livenessConn struct {
	net.Conn
	lastRead atomic.Int64
}

type livenessReliableConn struct {
	piccolo.ReliableConn
	lastRead atomic.Int64
}

func (c *livenessReliableConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	frame, err := c.ReliableConn.ReadFrame(ctx, dst)
	if err == nil && len(frame) > 0 {
		c.lastRead.Store(time.Now().UnixNano())
	}
	return frame, err
}

func (c *livenessConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.lastRead.Store(time.Now().UnixNano())
	}
	return n, err
}

// probe pings the peer and closes the link once it stops answering; a phone that
// vanishes sends no FIN, so TCP alone would take minutes to notice.
func (c *livenessConn) probe(wsConn piccolo.ReliableConn, stop <-chan struct{}) {
	c.lastRead.Store(time.Now().UnixNano())
	pinger, ok := wsConn.(interface{ Ping() error })
	if !ok {
		return
	}
	tick := time.NewTicker(probeInterval)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		if pinger.Ping() != nil || time.Since(time.Unix(0, c.lastRead.Load())) > peerTimeout {
			_ = wsConn.Close()
			return
		}
	}
}
