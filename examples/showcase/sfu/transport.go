package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/GetStream/getstream-go-webrtc/piccolo"
	"github.com/GetStream/getstream-go-webrtc/quicmedia"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/quic-go/quic-go"
)

const (
	wsSignalPath     = "/signal/v2"
	handshakeTimeout = 5 * time.Second
	wsWriteTimeout   = 2 * time.Second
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
	quicLn, err := quicTr.Listen(ca.QUICTLSConfig(), &quic.Config{
		EnableDatagrams:       true,
		MaxIncomingUniStreams: piccolo.MaxIncomingUniStreams,
		MaxIdleTimeout:        30 * time.Second,
		KeepAlivePeriod:       5 * time.Second,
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
	fc := piccolo.NewQUICStreamConn(stream, mc.EphemeralSender(), func() error {
		mc.Stop()
		return qc.CloseWithError(0, "closed")
	})
	nl.node.serveConn(nl.ctx, fc, mc, qc, "quic")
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
	tlsConn := tls.Server(raw, nl.ca.TCPTLSConfig())
	hsCtx, cancel := context.WithTimeout(nl.ctx, handshakeTimeout)
	err := tlsConn.HandshakeContext(hsCtx)
	cancel()
	if err != nil {
		_ = raw.Close()
		return
	}
	if tlsConn.ConnectionState().NegotiatedProtocol == piccolo.ALPN {
		fc, mc := piccolo.WrapMediaTunnel(nl.ctx, piccolo.NewTCPConn(tlsConn))
		defer func() { _ = fc.Close(); mc.Wait() }()
		nl.node.serveConn(nl.ctx, fc, mc, nil, "tcp")
		return
	}
	_ = tlsConn.SetDeadline(time.Now().Add(handshakeTimeout))
	u := ws.Upgrader{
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
	fc, mc := piccolo.WrapMediaTunnel(nl.ctx, newWSServerConn(tlsConn))
	defer func() { _ = fc.Close(); mc.Wait() }()
	nl.node.serveConn(nl.ctx, fc, mc, nil, "wss")
}

// wsServerConn implements piccolo.ReliableConn for a server-side binary WebSocket.
type wsServerConn struct {
	conn     net.Conn
	br       *bufio.Reader
	rd       wsutil.Reader
	ctrl     func(ws.Header, io.Reader) error
	writeMu  sync.Mutex
	writeErr error
}

func newWSServerConn(conn net.Conn) *wsServerConn {
	c := &wsServerConn{
		conn: conn,
		br:   bufio.NewReaderSize(conn, 8192),
		ctrl: wsutil.ControlFrameHandler(conn, ws.StateServerSide),
	}
	c.rd = wsutil.Reader{Source: c.br, State: ws.StateServerSide, OnIntermediate: c.handleCtrl}
	return c
}

func (c *wsServerConn) Transport() string    { return "wss" }
func (c *wsServerConn) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }
func (c *wsServerConn) Close() error         { return c.conn.Close() }

func (c *wsServerConn) handleCtrl(h ws.Header, r io.Reader) error {
	if h.Length < 0 || h.Length > 125 {
		return fmt.Errorf("ws control frame length %d invalid", h.Length)
	}
	var payloadBuf [125]byte
	payload := payloadBuf[:h.Length]
	if h.Length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return err
		}
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if h.OpCode == ws.OpClose {
		_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
		_ = c.ctrl(h, bytes.NewReader(payload))
		return io.EOF
	}
	if c.writeErr != nil {
		return c.writeErr
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
	if err := c.ctrl(h, bytes.NewReader(payload)); err != nil {
		c.writeErr = err
		return err
	}
	return nil
}

func (c *wsServerConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	return piccolo.WithReadDeadline(ctx, c.conn.SetReadDeadline, func() { _ = c.conn.SetReadDeadline(time.Time{}) }, func() ([]byte, error) {
		for {
			hdr, err := c.rd.NextFrame()
			if err != nil {
				return nil, err
			}
			if hdr.OpCode.IsControl() {
				if err := c.handleCtrl(hdr, &c.rd); err != nil {
					return nil, err
				}
				continue
			}
			if hdr.Length <= 0 || hdr.Length > piccolo.MaxMessageBytes {
				return nil, fmt.Errorf("invalid ws frame length %d", hdr.Length)
			}
			if hdr.OpCode != ws.OpBinary {
				return nil, fmt.Errorf("unexpected ws opcode %d", hdr.OpCode)
			}
			buf := dst
			if cap(buf) < int(hdr.Length) {
				buf = make([]byte, hdr.Length)
			} else {
				buf = buf[:hdr.Length]
			}
			if _, err := io.ReadFull(&c.rd, buf); err != nil {
				return nil, err
			}
			if !hdr.Fin {
				return nil, errors.New("fragmented ws frames unsupported")
			}
			return buf, nil
		}
	})
}

func (c *wsServerConn) WriteFrame(ctx context.Context, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return c.writeErr
	}
	dl := time.Now().Add(wsWriteTimeout)
	if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
		dl = ctxDL
	}
	_ = c.conn.SetWriteDeadline(dl)
	if err := wsutil.WriteServerBinary(c.conn, frame); err != nil {
		c.writeErr = err
		return err
	}
	return nil
}
