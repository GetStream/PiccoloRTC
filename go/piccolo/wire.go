// Package piccolo implements the Piccolo call signaling protocol client SDK and
// shared wire/transport primitives for both public Go clients and video-sfu.
// Packet framing, RTP/RED, RTCP, and QST1 stats stay in package quicmedia.
package piccolo

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GetStream/PiccoloRTC/go/piccolopb"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/quic-go/quic-go"

	"github.com/GetStream/PiccoloRTC/go/quicmedia"
)

const (
	// ALPN identifies the Piccolo signaling protocol on QUIC and TLS/TCP connections.
	ALPN = "stream-sfu-v2"

	// MaxMessageBytes bounds a single [type][payload] frame on a ReliableConn.
	MaxMessageBytes = 64 * 1024

	// MaxChunkBytes is the default CallState snapshot/delta chunk cap.
	MaxChunkBytes = 4 * 1024

	maxConsecutiveControlFrames = 16
	maxControlFramesPerWindow   = 64
	controlFrameWindow          = time.Second
	maxWSControlPayloadBytes    = 125 // RFC 6455 §5.5 control frame payload limit.
	maxWSHandshakeBytes         = 16 * 1024
	maxWSFragments              = 64
	tcpFrameReadTimeout         = 5 * time.Second
	writeTimeout                = 2 * time.Second
)

const maxPooledFrameCap = binary.MaxVarintLen64 + MaxMessageBytes

var varintBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 256)
		return &b
	},
}

// Sentinel errors shared by Piccolo servers, backends, and clients.
var (
	ErrUnauthorized  = errors.New("piccolo: unauthorized")
	ErrForbidden     = errors.New("piccolo: forbidden")
	ErrCallFull      = errors.New("piccolo: call full")
	ErrCallEnded     = errors.New("piccolo: call ended")
	ErrKicked        = errors.New("piccolo: kicked")
	ErrE2EERequired  = errors.New("piccolo: e2ee required")
	ErrInvalid       = errors.New("piccolo: invalid request")
	ErrUnavailable   = errors.New("piccolo: unavailable")
	ErrResumeExpired = errors.New("piccolo: resume token expired")
	ErrResumeInvalid = errors.New("piccolo: invalid resume token")
	ErrClosed        = errors.New("piccolo: closed")
)

// ReliableConn is the mandatory, ordered, reliable transport for all call state
// and control messages (Attach, Attached, CallState, Publish, Subscribe,
// SessionUpdate, Migrate, Close). Backed by QUIC stream 0, varint TLS/TCP, binary
// WebSocket, WebTransport, or an in-memory test pipe.
// ReadFrame reuses dst[:0] when large enough for zero-alloc steady-state reads.
type ReliableConn interface {
	ReadFrame(ctx context.Context, dst []byte) ([]byte, error)
	WriteFrame(ctx context.Context, frame []byte) error
	Close() error
}

// EphemeralSender is an optional unreliable, drop-oldest channel (QUIC Flow 3:
// FlowEphemeral) for best-effort messages where newer frames supersede older ones
// (unreliable CustomEvent). Falls back to ReliableConn when unavailable (TCP/WSS).
type EphemeralSender interface {
	SendDatagram(frame []byte) error
}

// EphemeralReceiver is an optional unreliable, drop-oldest channel for receiving
// best-effort messages (unreliable CustomEvent) on QUIC FlowEphemeral / WebTransport.
// ReceiveDatagram reuses dst[:0] when large enough for zero-alloc steady-state reads.
type EphemeralReceiver interface {
	ReceiveDatagram(ctx context.Context, dst []byte) ([]byte, error)
}

// CloseAction classifies how a client should react to a CloseCode.
type CloseAction uint8

const (
	CloseTerminal CloseAction = iota
	CloseRetryBackoff
	CloseRefreshToken
)

// ActionForCloseCode derives reconnect behavior solely from code.
func ActionForCloseCode(code piccolopb.CloseCode) CloseAction {
	switch code {
	case piccolopb.CloseCode_CLOSE_CODE_DRAIN,
		piccolopb.CloseCode_CLOSE_CODE_CALL_FULL,
		piccolopb.CloseCode_CLOSE_CODE_UNAVAILABLE:
		return CloseRetryBackoff
	case piccolopb.CloseCode_CLOSE_CODE_RESUME_EXPIRED,
		piccolopb.CloseCode_CLOSE_CODE_UNAUTHORIZED:
		return CloseRefreshToken
	default:
		return CloseTerminal
	}
}

// CloneTLS clones cfg (or creates a default TLS 1.3 config) with the given ALPNs.
func CloneTLS(cfg *tls.Config, alpns ...string) *tls.Config {
	var t *tls.Config
	if cfg != nil {
		t = cfg.Clone()
	} else {
		t = &tls.Config{}
	}
	t.MinVersion = tls.VersionTLS13
	if len(alpns) > 0 {
		t.NextProtos = append([]string(nil), alpns...)
	}
	return t
}

// WriteVarintFrame writes a uvarint length-prefixed frame to w in a single Write call.
func WriteVarintFrame(w io.Writer, payload []byte) error {
	if len(payload) > MaxMessageBytes {
		return fmt.Errorf("%w: frame size %d exceeds %d", ErrInvalid, len(payload), MaxMessageBytes)
	}
	var hdr [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(hdr[:], uint64(len(payload)))
	total := n + len(payload)

	bp := varintBufPool.Get().(*[]byte)
	buf := reuseOrGrow(*bp, total)
	copy(buf, hdr[:n])
	copy(buf[n:], payload)
	written, err := w.Write(buf)
	if err == nil && written != total {
		err = io.ErrShortWrite
	}
	if cap(buf) <= maxPooledFrameCap {
		*bp = buf[:0]
		varintBufPool.Put(bp)
	}
	return err
}

func reuseOrGrow(dst []byte, n int) []byte {
	if cap(dst) >= n {
		return dst[:n]
	}
	return make([]byte, n)
}

func readCanonicalUvarint(r *bufio.Reader) (uint64, error) {
	var x uint64
	var s uint
	for i := range binary.MaxVarintLen64 {
		b, err := r.ReadByte()
		if err != nil {
			if i > 0 && errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		if b < 0x80 {
			if i == binary.MaxVarintLen64-1 && b > 1 {
				return 0, errors.New("piccolo: varint overflows uint64")
			}
			if i > 0 && b == 0 {
				return 0, errors.New("piccolo: non-minimal varint")
			}
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, errors.New("piccolo: varint overflows uint64")
}

// ReadVarintFrame reads one bounded canonical uvarint length-prefixed frame from r into dst[:0],
// reusing dst when its capacity is sufficient.
func ReadVarintFrame(r *bufio.Reader, dst []byte) ([]byte, error) {
	n, err := readCanonicalUvarint(r)
	if err != nil {
		return nil, err
	}
	if n == 0 || n > MaxMessageBytes {
		return nil, fmt.Errorf("piccolo: invalid frame length %d", n)
	}
	buf := reuseOrGrow(dst, int(n))
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

type vtMessage interface {
	SizeVT() int
	MarshalToSizedBufferVT([]byte) (int, error)
}

// MarshalTypedFrameInto encodes [frameType][proto3 bytes] into dst[:0], allowing
// zero-length proto3 payloads (e.g. empty Publish/Subscribe/Close), and enforces MaxMessageBytes.
func MarshalTypedFrameInto(dst []byte, frameType byte, m vtMessage) ([]byte, error) {
	sz := m.SizeVT()
	total := 1 + sz
	if total > MaxMessageBytes {
		return nil, fmt.Errorf("piccolo: frame size %d out of range", total)
	}
	buf := reuseOrGrow(dst, total)
	buf[0] = frameType
	if sz > 0 {
		if _, err := m.MarshalToSizedBufferVT(buf[1:]); err != nil {
			return nil, err
		}
	}
	return buf[:total], nil
}

// MarshalTypedFrame encodes [frameType][proto3 bytes] and enforces MaxMessageBytes.
func MarshalTypedFrame(frameType byte, m vtMessage) ([]byte, error) {
	return MarshalTypedFrameInto(nil, frameType, m)
}

// TypedFrameSize returns the serialized wire size (1 + proto3 payload size).
func TypedFrameSize(m vtMessage) int {
	return 1 + m.SizeVT()
}

// WithReadDeadline runs fn with ctx's deadline/cancellation synchronized so a
// cancellation callback cannot poison a subsequent read after resetDeadline.
func WithReadDeadline(
	ctx context.Context,
	setDeadline func(time.Time) error,
	resetDeadline func(),
	fn func() ([]byte, error),
) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var mu sync.Mutex
	done := false
	var dl time.Time
	hadDeadline := false
	if d, ok := ctx.Deadline(); ok {
		dl = d
		_ = setDeadline(dl)
		hadDeadline = true
	}
	var stop func() bool
	if ctx.Done() != nil {
		stop = context.AfterFunc(ctx, func() {
			mu.Lock()
			if !done {
				_ = setDeadline(time.Unix(1, 0))
			}
			mu.Unlock()
		})
	}
	b, err := fn()
	stopped := stop == nil || stop()
	mu.Lock()
	done = true
	if (err == nil || hadDeadline || !stopped) && resetDeadline != nil {
		resetDeadline()
	}
	mu.Unlock()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if hadDeadline && errors.Is(err, os.ErrDeadlineExceeded) && !time.Now().Before(dl) {
			return nil, context.DeadlineExceeded
		}
	}
	return b, err
}

// BidiStream is the minimal bidirectional QUIC or WebTransport stream interface
// wrapped by NewStreamConn.
type BidiStream interface {
	io.ReadWriteCloser
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

// UniReceiveStream is the minimal unidirectional receive stream interface.
type UniReceiveStream interface {
	io.Reader
	SetReadDeadline(time.Time) error
	CancelRead(quic.StreamErrorCode)
}

// UniSendStream is the minimal unidirectional send stream interface.
type UniSendStream interface {
	io.WriteCloser
	SetWriteDeadline(time.Time) error
	CancelWrite(quic.StreamErrorCode)
}

// UniStreamSession abstracts unidirectional stream accept/open over a QUIC or
// WebTransport session.
type UniStreamSession interface {
	Context() context.Context
	AcceptUniStream(context.Context) (UniReceiveStream, error)
	OpenUniStreamSync(context.Context) (UniSendStream, error)
}

type quicStreamConn struct {
	stream     BidiStream
	transport  string
	r          *bufio.Reader
	writeMu    sync.Mutex
	closed     bool
	closing    atomic.Bool
	writeErr   error
	remoteAddr net.Addr
	onClose    func() error
	closeOnce  sync.Once
	closeErr   error
}

type quicConnStream struct {
	*quicStreamConn
	qc *quic.Conn
}

func (c *quicConnStream) UnwrapQUIC() *quic.Conn { return c.qc }
func (c *quicConnStream) UnwrapUniSession() UniStreamSession {
	return NewQUICUniSession(c.qc)
}

func (c *quicConnStream) RemoteAddr() net.Addr {
	if c.qc != nil {
		return c.qc.RemoteAddr()
	}
	return c.quicStreamConn.RemoteAddr()
}

type quicConnDatagramStream struct {
	*quicConnStream
	dgram EphemeralSender
}

func (c *quicConnDatagramStream) SendDatagram(frame []byte) error {
	return c.dgram.SendDatagram(frame)
}

type quicStreamDatagramConn struct {
	ReliableConn
	dgram EphemeralSender
}

func (c *quicStreamDatagramConn) Unwrap() ReliableConn { return c.ReliableConn }
func (c *quicStreamDatagramConn) Transport() string    { return connTransport(c.ReliableConn) }
func (c *quicStreamDatagramConn) RemoteAddr() net.Addr {
	if rp, ok := c.ReliableConn.(interface{ RemoteAddr() net.Addr }); ok {
		return rp.RemoteAddr()
	}
	return nil
}

func (c *quicStreamDatagramConn) SendDatagram(frame []byte) error {
	return c.dgram.SendDatagram(frame)
}

func connTransport(c ReliableConn) string {
	if tp, ok := c.(interface{ Transport() string }); ok {
		return tp.Transport()
	}
	return "quic"
}

func wrapStreamDatagram(base ReliableConn, dgram EphemeralSender) ReliableConn {
	if dgram == nil {
		return base
	}
	return &quicStreamDatagramConn{ReliableConn: base, dgram: dgram}
}

func newBaseStreamConn(stream BidiStream, transport string, remoteAddr net.Addr, dgram EphemeralSender, onClose func() error) *quicStreamConn {
	if transport == "" {
		transport = "quic"
	}
	if remoteAddr == nil && dgram != nil {
		if addrProv, ok := dgram.(interface{ RemoteAddr() net.Addr }); ok {
			remoteAddr = addrProv.RemoteAddr()
		}
	}
	return &quicStreamConn{
		stream:     stream,
		transport:  transport,
		r:          bufio.NewReaderSize(stream, 8192),
		remoteAddr: remoteAddr,
		onClose:    onClose,
	}
}

// NewQUICStreamConn wraps one bidirectional QUIC stream as a ReliableConn.
// When dgram is non-nil, the returned value also implements EphemeralSender.
func NewQUICStreamConn(qc *quic.Conn, stream *quic.Stream, dgram EphemeralSender, onClose func() error) ReliableConn {
	base := newBaseStreamConn(stream, "quic", nil, dgram, onClose)
	if qc != nil {
		qs := &quicConnStream{quicStreamConn: base, qc: qc}
		if dgram != nil {
			return &quicConnDatagramStream{quicConnStream: qs, dgram: dgram}
		}
		return qs
	}
	return wrapStreamDatagram(base, dgram)
}

// NewStreamConn wraps any bidirectional stream (such as a WebTransport stream)
// as a ReliableConn with the given transport label and optional datagram sender.
func NewStreamConn(stream BidiStream, transport string, remoteAddr net.Addr, dgram EphemeralSender, onClose func() error) ReliableConn {
	return wrapStreamDatagram(newBaseStreamConn(stream, transport, remoteAddr, dgram, onClose), dgram)
}

func (c *quicStreamConn) Transport() string    { return c.transport }
func (c *quicStreamConn) RemoteAddr() net.Addr { return c.remoteAddr }

func (c *quicStreamConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	if ctx.Done() == nil {
		return ReadVarintFrame(c.r, dst)
	}
	return WithReadDeadline(
		ctx,
		c.stream.SetReadDeadline,
		func() { _ = c.stream.SetReadDeadline(time.Time{}) },
		func() ([]byte, error) { return ReadVarintFrame(c.r, dst) },
	)
}

func (c *quicStreamConn) WriteFrame(ctx context.Context, frame []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed || c.closing.Load() {
		return ErrClosed
	}
	if c.writeErr != nil {
		return c.writeErr
	}
	if entered, err := withWriteDeadline(ctx, c.stream.SetWriteDeadline, func() error {
		return WriteVarintFrame(c.stream, frame)
	}); err != nil {
		if entered {
			c.writeErr = err
		}
		return err
	}
	return nil
}

func (c *quicStreamConn) Close() error {
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		c.stream.CancelRead(0)
		// Expire any flow-control-stalled WriteVarintFrame before taking writeMu.
		_ = c.stream.SetWriteDeadline(time.Unix(1, 0))
		// Half-close write side cleanly (FIN) before falling back to CancelWrite
		// so final Close frames are delivered reliably instead of being reset.
		c.writeMu.Lock()
		c.closed = true
		if c.writeErr != nil {
			c.stream.CancelWrite(0)
		} else {
			_ = c.stream.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
			if err := c.stream.Close(); err != nil {
				c.stream.CancelWrite(0)
			}
		}
		c.writeMu.Unlock()
		if c.onClose != nil {
			c.closeErr = c.onClose()
		}
	})
	return c.closeErr
}

type tcpFrameConn struct {
	conn     *tls.Conn
	r        *bufio.Reader
	writeMu  sync.Mutex
	writeErr error
}

// NewTCPConn wraps a TLS/TCP connection carrying varint length-prefixed Piccolo frames.
func NewTCPConn(conn *tls.Conn) ReliableConn {
	return &tcpFrameConn{conn: conn, r: bufio.NewReaderSize(conn, 8192)}
}

func (c *tcpFrameConn) Transport() string    { return "tcp" }
func (c *tcpFrameConn) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }

func (c *tcpFrameConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	return WithReadDeadline(
		ctx,
		c.conn.SetReadDeadline,
		func() { _ = c.conn.SetReadDeadline(time.Time{}) },
		func() (b []byte, err error) {
			if _, err = c.r.Peek(1); err != nil {
				return nil, err
			}
			dl := time.Now().Add(tcpFrameReadTimeout)
			if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
				dl = ctxDL
			}
			_ = c.conn.SetReadDeadline(dl)
			defer func() {
				if err != nil {
					_ = c.conn.SetReadDeadline(time.Time{})
				}
			}()
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			return ReadVarintFrame(c.r, dst)
		},
	)
}

// writeDeadline is writeTimeout from now, or the deadline of ctx if that comes first.
func writeDeadline(ctx context.Context) time.Time {
	dl := time.Now().Add(writeTimeout)
	if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
		return ctxDL
	}
	return dl
}

// withWriteDeadline runs fn with writeTimeout (or ctx's deadline, if earlier) and
// expires the write deadline if ctx is canceled while fn is blocked.
// entered is true iff fn was invoked (so callers only latch a fatal write error
// when the underlying stream may have been partially written).
func withWriteDeadline(ctx context.Context, setDeadline func(time.Time) error, fn func() error) (entered bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var mu sync.Mutex
	done := false
	_ = setDeadline(writeDeadline(ctx))
	var stop func() bool
	if ctx.Done() != nil {
		stop = context.AfterFunc(ctx, func() {
			mu.Lock()
			if !done {
				_ = setDeadline(time.Unix(1, 0))
			}
			mu.Unlock()
		})
	}
	err = fn()
	stopped := stop == nil || stop()
	mu.Lock()
	done = true
	if err == nil && !stopped {
		_ = setDeadline(time.Time{})
	}
	mu.Unlock()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return true, ctxErr
		}
	}
	return true, err
}

func (c *tcpFrameConn) WriteFrame(ctx context.Context, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return c.writeErr
	}
	if entered, err := withWriteDeadline(ctx, c.conn.SetWriteDeadline, func() error {
		return WriteVarintFrame(c.conn, frame)
	}); err != nil {
		if entered {
			c.writeErr = err
		}
		return err
	}
	return nil
}

func (c *tcpFrameConn) Close() error { return c.conn.Close() }

type gobwasWSConn struct {
	conn         net.Conn
	br           *bufio.Reader
	state        ws.State
	transport    string
	writeMu      sync.Mutex
	writeErr     error
	ctrlWinStart time.Time
	ctrlWinCount int
}

func newGobwasWSConn(conn net.Conn, br *bufio.Reader, state ws.State) ReliableConn {
	transport := "ws"
	if state == ws.StateServerSide {
		transport = "wss"
	}
	return newGobwasWSConnWithTransport(conn, br, state, transport)
}

func newGobwasWSConnWithTransport(conn net.Conn, br *bufio.Reader, state ws.State, transport string) ReliableConn {
	if br == nil {
		br = bufio.NewReaderSize(conn, 8192)
	}
	return &gobwasWSConn{conn: conn, br: br, state: state, transport: transport}
}

// NewGobwasWSConn wraps a client-side WebSocket net.Conn (dialed with gobwas/ws)
// as a ReliableConn, replying to Ping control frames automatically.
func NewGobwasWSConn(conn net.Conn, br *bufio.Reader) ReliableConn {
	return newGobwasWSConn(conn, br, ws.StateClientSide)
}

// NewGobwasWSServerConn wraps a server-side WebSocket net.Conn (upgraded with
// gobwas/ws) as a ReliableConn, sharing the same frame/control handling as clients.
func NewGobwasWSServerConn(conn net.Conn, br *bufio.Reader) ReliableConn {
	return newGobwasWSConn(conn, br, ws.StateServerSide)
}

func (c *gobwasWSConn) Transport() string {
	if c.transport != "" {
		return c.transport
	}
	if c.state == ws.StateServerSide {
		return "wss"
	}
	return "ws"
}
func (c *gobwasWSConn) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }

func (c *gobwasWSConn) ReadFrame(ctx context.Context, dst []byte) ([]byte, error) {
	return WithReadDeadline(
		ctx,
		c.conn.SetReadDeadline,
		func() { _ = c.conn.SetReadDeadline(time.Time{}) },
		func() ([]byte, error) {
			ctrlHandler := wsutil.ControlFrameHandler(c.conn, c.state)
			ctrlCount := 0
			inFrag := false
			controlHandler := func(h ws.Header, r io.Reader) error {
				now := time.Now()
				if c.ctrlWinStart.IsZero() || now.Sub(c.ctrlWinStart) >= controlFrameWindow {
					c.ctrlWinStart = now
					c.ctrlWinCount = 0
					if !inFrag && c.state == ws.StateClientSide {
						ctrlCount = 0
					}
				}
				c.ctrlWinCount++
				if c.ctrlWinCount > maxControlFramesPerWindow {
					return fmt.Errorf("piccolo: ws control frame rate exceeded")
				}
				if inFrag || h.OpCode != ws.OpPong {
					ctrlCount++
					if ctrlCount > maxConsecutiveControlFrames {
						return fmt.Errorf("piccolo: too many consecutive ws control frames")
					}
				}
				if h.Length < 0 || h.Length > maxWSControlPayloadBytes {
					return fmt.Errorf("piccolo: invalid ws control frame length %d", h.Length)
				}
				// Read the bounded control payload completely before acquiring writeMu
				// so a stalled Ping payload cannot block Leave or other writers.
				var payloadBuf [maxWSControlPayloadBytes]byte
				payload := payloadBuf[:h.Length]
				if h.Length > 0 {
					if _, err := io.ReadFull(r, payload); err != nil {
						return err
					}
				}
				if h.OpCode == ws.OpPong {
					return nil
				}
				c.writeMu.Lock()
				defer c.writeMu.Unlock()
				if h.OpCode == ws.OpClose {
					_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
					_ = ctrlHandler(h, bytes.NewReader(payload))
					return io.EOF
				}
				if c.writeErr != nil {
					return c.writeErr
				}
				_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
				if err := ctrlHandler(h, bytes.NewReader(payload)); err != nil {
					c.writeErr = err
					return err
				}
				return nil
			}
			rd := &wsutil.Reader{
				Source:          c.br,
				State:           c.state,
				CheckUTF8:       false,
				SkipHeaderCheck: false,
				OnIntermediate:  controlHandler,
			}
			fragCount := 0
			var buf []byte
			total := 0
			for {
				hdr, err := rd.NextFrame()
				if err != nil {
					return nil, err
				}
				if hdr.OpCode.IsControl() {
					// When fragmented, wsutil.Reader.NextFrame already invoked
					// OnIntermediate (controlHandler) and drained the frame body.
					if !inFrag {
						if err := controlHandler(hdr, rd); err != nil {
							return nil, err
						}
					}
					continue
				}
				if !inFrag {
					ctrlCount = 0
					if hdr.OpCode != ws.OpBinary {
						return nil, fmt.Errorf("piccolo: unexpected ws opcode %d (fin=%v)", hdr.OpCode, hdr.Fin)
					}
					if hdr.Length < 0 || hdr.Length > MaxMessageBytes {
						return nil, fmt.Errorf("piccolo: invalid ws frame length %d", hdr.Length)
					}
					if hdr.Fin {
						if hdr.Length == 0 {
							return nil, fmt.Errorf("piccolo: invalid ws frame length %d", hdr.Length)
						}
						out := reuseOrGrow(dst, int(hdr.Length))
						if _, err := io.ReadFull(rd, out); err != nil {
							return nil, err
						}
						return out, nil
					}
					inFrag = true
					if hdr.Length > 0 {
						buf = reuseOrGrow(dst, int(hdr.Length))
						if _, err := io.ReadFull(rd, buf); err != nil {
							return nil, err
						}
						total = int(hdr.Length)
					} else {
						buf = dst[:0]
						total = 0
					}
					continue
				}
				if hdr.OpCode != ws.OpContinuation {
					return nil, fmt.Errorf("piccolo: unexpected ws opcode %d during fragmentation (fin=%v)", hdr.OpCode, hdr.Fin)
				}
				if hdr.Length == 0 && !hdr.Fin {
					return nil, fmt.Errorf("piccolo: empty non-final ws continuation frame")
				}
				fragCount++
				if fragCount > maxWSFragments {
					return nil, fmt.Errorf("piccolo: too many ws fragments (%d)", fragCount)
				}
				if hdr.Length > 0 {
					ctrlCount = 0
				}
				if hdr.Length < 0 || hdr.Length > MaxMessageBytes-int64(total) {
					return nil, fmt.Errorf("piccolo: invalid ws frame length %d", int64(total)+hdr.Length)
				}
				if hdr.Length > 0 {
					need := total + int(hdr.Length)
					if cap(buf) < need {
						next := make([]byte, need, max(need, cap(buf)*2))
						copy(next, buf[:total])
						buf = next
					} else {
						buf = buf[:need]
					}
					if _, err := io.ReadFull(rd, buf[total:need]); err != nil {
						return nil, err
					}
					total = need
				}
				if hdr.Fin {
					if total == 0 {
						return nil, fmt.Errorf("piccolo: invalid ws frame length 0")
					}
					return buf[:total], nil
				}
			}
		},
	)
}

func (c *gobwasWSConn) WriteFrame(ctx context.Context, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return c.writeErr
	}
	if entered, err := withWriteDeadline(ctx, c.conn.SetWriteDeadline, func() error {
		return wsutil.WriteMessage(c.conn, c.state, ws.OpBinary, frame)
	}); err != nil {
		if entered {
			c.writeErr = err
		}
		return err
	}
	return nil
}

// Ping sends an empty WebSocket Ping. Peers answer from their network stack, so it
// works as a liveness probe even when their timers are throttled (hidden browser tabs).
func (c *gobwasWSConn) Ping() error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeErr != nil {
		return c.writeErr
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := wsutil.WriteMessage(c.conn, c.state, ws.OpPing, nil); err != nil {
		c.writeErr = err
		return err
	}
	return nil
}

func (c *gobwasWSConn) Close() error { return c.conn.Close() }

// ClientConn wraps a client-side ReliableConn with typed frame helpers and
// reusable scratch buffers for zero-alloc steady-state reads and writes.
type ClientConn struct {
	fc     ReliableConn
	sendMu sync.Mutex
	rxBuf  []byte
	txBuf  []byte
}

// NewClientConn wraps fc as a typed ClientConn.
func NewClientConn(fc ReliableConn) *ClientConn { return &ClientConn{fc: fc} }

// ReliableConn returns the underlying ReliableConn.
func (c *ClientConn) ReliableConn() ReliableConn { return c.fc }

// SendTypedFrame marshals and writes [frameType][proto3 bytes] using c.txBuf when large enough.
func (c *ClientConn) SendTypedFrame(ctx context.Context, frameType byte, m vtMessage) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	b, err := MarshalTypedFrameInto(c.txBuf[:0], frameType, m)
	if err != nil {
		return err
	}
	c.txBuf = b[:0]
	return c.fc.WriteFrame(ctx, b)
}

// ReadRawFrame reads the next raw [type][payload] frame, reusing c.rxBuf.
func (c *ClientConn) ReadRawFrame(ctx context.Context) ([]byte, error) {
	b, err := c.fc.ReadFrame(ctx, c.rxBuf[:0])
	if err != nil {
		return nil, err
	}
	c.rxBuf = b[:0]
	return b, nil
}

// Close closes the underlying ReliableConn.
func (c *ClientConn) Close() error { return c.fc.Close() }

type quicUniSession struct {
	qc *quic.Conn
}

func (q quicUniSession) Context() context.Context { return q.qc.Context() }
func (q quicUniSession) AcceptUniStream(ctx context.Context) (UniReceiveStream, error) {
	return q.qc.AcceptUniStream(ctx)
}

func (q quicUniSession) OpenUniStreamSync(ctx context.Context) (UniSendStream, error) {
	return q.qc.OpenUniStreamSync(ctx)
}

// NewQUICUniSession adapts qc to UniStreamSession, returning nil if qc is nil.
func NewQUICUniSession(qc *quic.Conn) UniStreamSession {
	if qc == nil {
		return nil
	}
	return quicUniSession{qc: qc}
}

// WriteUniFrame writes one raw [type][payload] frame on a fresh QUIC unidirectional
// stream and closes it with FIN (FIN terminates the frame, so no length prefix is needed).
func WriteUniFrame(ctx context.Context, qc *quic.Conn, frame []byte) error {
	sess := NewQUICUniSession(qc)
	if sess == nil {
		return ErrUnavailable
	}
	return WriteUniStreamFrame(ctx, sess, frame)
}

// WriteUniStreamFrame writes one raw [type][payload] frame on a fresh
// unidirectional stream opened from sess and closes it with FIN.
func WriteUniStreamFrame(ctx context.Context, sess UniStreamSession, frame []byte) error {
	if sess == nil {
		return ErrUnavailable
	}
	if len(frame) == 0 || len(frame) > MaxUniStreamMessageBytes {
		return fmt.Errorf("%w: uni-stream frame size %d out of range", ErrInvalid, len(frame))
	}
	dl := time.Now().Add(UniStreamReadTimeout)
	if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
		dl = ctxDL
	}
	openCtx, cancel := context.WithDeadline(ctx, dl)
	defer cancel()
	st, err := sess.OpenUniStreamSync(openCtx)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(openCtx, func() { st.CancelWrite(0) })
	defer stop()
	if err := st.SetWriteDeadline(dl); err != nil {
		st.CancelWrite(0)
		return err
	}
	if _, err := st.Write(frame); err != nil {
		st.CancelWrite(0)
		return err
	}
	if err := st.Close(); err != nil {
		st.CancelWrite(0)
		return err
	}
	return nil
}

// ReadUniFrame reads one raw [type][payload] frame terminated by FIN from a QUIC
// unidirectional stream, enforcing 1..=maxBytes with UniStreamReadTimeout.
func ReadUniFrame(ctx context.Context, st *quic.ReceiveStream, maxBytes int) ([]byte, error) {
	if st == nil {
		return nil, ErrInvalid
	}
	if maxBytes <= 0 || maxBytes > MaxUniStreamMessageBytes {
		maxBytes = MaxUniStreamMessageBytes
	}
	readCtx, cancel := context.WithTimeout(ctx, UniStreamReadTimeout)
	defer cancel()
	if dl, ok := readCtx.Deadline(); ok {
		_ = st.SetReadDeadline(dl)
	}
	stop := context.AfterFunc(readCtx, func() {
		st.CancelRead(0)
	})
	defer stop()

	buf, err := io.ReadAll(io.LimitReader(st, int64(maxBytes)+1))
	if err != nil {
		st.CancelRead(0)
		return nil, err
	}
	if len(buf) == 0 || len(buf) > maxBytes {
		st.CancelRead(0)
		return nil, fmt.Errorf("piccolo: invalid uni-stream frame length %d", len(buf))
	}
	return buf, nil
}

func interleaveUDPAddrs(ips []net.IPAddr, port int) []net.UDPAddr {
	var v6, v4 []net.UDPAddr
	for _, ipa := range ips {
		ua := net.UDPAddr{IP: ipa.IP, Port: port, Zone: ipa.Zone}
		if ipa.IP.To4() != nil {
			v4 = append(v4, ua)
		} else {
			v6 = append(v6, ua)
		}
	}
	const maxCandidates = 4
	out := make([]net.UDPAddr, 0, min(len(v6)+len(v4), maxCandidates))
	for i := 0; len(out) < maxCandidates && (i < len(v6) || i < len(v4)); i++ {
		if i < len(v6) {
			out = append(out, v6[i])
		}
		if i < len(v4) && len(out) < maxCandidates {
			out = append(out, v4[i])
		}
	}
	return out
}

func dialQUICHappyEyeballs(
	ctx context.Context,
	targets []net.UDPAddr,
	tlsCfg *tls.Config,
	qCfg *quic.Config,
) (*quic.Conn, *quic.Stream, *quic.Transport, net.PacketConn, error) {
	type dialResult struct {
		conn   *quic.Conn
		stream *quic.Stream
		tr     *quic.Transport
		pc     net.PacketConn
	}
	dialCtx, dialCancel := context.WithCancel(ctx)
	defer dialCancel()
	var won atomic.Bool
	winCh := make(chan dialResult, 1)
	errCh := make(chan error, len(targets))

	start := func(target net.UDPAddr) {
		go func() {
			network := "udp6"
			var laddr *net.UDPAddr
			if target.IP.To4() != nil {
				network = "udp4"
			} else {
				laddr = &net.UDPAddr{IP: net.IPv6unspecified}
			}
			pc, err := net.ListenUDP(network, laddr)
			if err != nil {
				errCh <- err
				return
			}
			tr := &quic.Transport{Conn: pc}
			conn, err := tr.Dial(dialCtx, &target, CloneTLS(tlsCfg, ALPN), qCfg)
			if err != nil {
				_ = tr.Close()
				_ = pc.Close()
				errCh <- err
				return
			}
			if !conn.ConnectionState().SupportsDatagrams.Remote {
				_ = conn.CloseWithError(1, "datagrams not supported")
				_ = tr.Close()
				_ = pc.Close()
				errCh <- fmt.Errorf("%w: remote peer does not support QUIC datagrams", ErrUnavailable)
				return
			}
			stream, err := conn.OpenStreamSync(dialCtx)
			if err != nil {
				_ = conn.CloseWithError(1, "open stream failed")
				_ = tr.Close()
				_ = pc.Close()
				errCh <- err
				return
			}
			if !won.CompareAndSwap(false, true) {
				_ = conn.CloseWithError(0, "lost race")
				_ = tr.Close()
				_ = pc.Close()
				return
			}
			winCh <- dialResult{conn: conn, stream: stream, tr: tr, pc: pc}
		}()
	}

	const happyEyeballsDelay = 250 * time.Millisecond
	nextIdx := 0
	inFlight := 0
	var firstErr error
	var timer *time.Timer
	var timerC <-chan time.Time
	launchNext := func() {
		start(targets[nextIdx])
		nextIdx++
		inFlight++
		if nextIdx < len(targets) {
			if timer == nil {
				timer = time.NewTimer(happyEyeballsDelay)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(happyEyeballsDelay)
			}
			timerC = timer.C
		} else {
			if timer != nil {
				timer.Stop()
			}
			timerC = nil
		}
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	launchNext()
	for inFlight > 0 || nextIdx < len(targets) {
		select {
		case res := <-winCh:
			return res.conn, res.stream, res.tr, res.pc, nil
		case err := <-errCh:
			inFlight--
			if firstErr == nil {
				firstErr = err
			}
			if nextIdx < len(targets) {
				launchNext()
			}
		case <-timerC:
			if nextIdx < len(targets) {
				launchNext()
			}
		case <-ctx.Done():
			if won.CompareAndSwap(false, true) {
				return nil, nil, nil, nil, ctx.Err()
			}
			res := <-winCh
			_ = res.conn.CloseWithError(0, "canceled")
			_ = res.tr.Close()
			_ = res.pc.Close()
			return nil, nil, nil, nil, ctx.Err()
		}
	}
	if firstErr != nil {
		return nil, nil, nil, nil, firstErr
	}
	return nil, nil, nil, nil, ErrUnavailable
}

func dialQUICAddrs(ctx context.Context, targets []net.UDPAddr, tlsCfg *tls.Config) (*ClientConn, *quic.Conn, error) {
	qCfg := &quic.Config{
		EnableDatagrams:       true,
		MaxIncomingUniStreams: MaxIncomingUniStreams,
		MaxIdleTimeout:        15 * time.Second,
		KeepAlivePeriod:       5 * time.Second,
	}
	conn, stream, tr, pc, err := dialQUICHappyEyeballs(ctx, targets, CloneTLS(tlsCfg, ALPN), qCfg)
	if err != nil {
		return nil, nil, err
	}
	closeResources := func(code quic.ApplicationErrorCode, msg string) error {
		err := conn.CloseWithError(code, msg)
		if tr != nil {
			_ = tr.Close()
		}
		if pc != nil {
			_ = pc.Close()
		}
		return err
	}
	dgram := quicmedia.NewFlowDatagramSender(conn, quicmedia.FlowEphemeral)
	fc := NewQUICStreamConn(conn, stream, dgram, func() error {
		return closeResources(0, "closed")
	})
	return NewClientConn(fc), conn, nil
}

// DialQUIC opens a QUIC connection with ALPN "stream-sfu-v2", datagrams enabled, and one bidi control stream.
// Fails with ErrUnavailable if the peer did not negotiate RFC 9221 datagram support.
func DialQUIC(ctx context.Context, addr string, tlsCfg *tls.Config) (*ClientConn, *quic.Conn, error) {
	host, portStr, splitErr := net.SplitHostPort(addr)
	if splitErr == nil && net.ParseIP(host) == nil {
		port, pErr := net.LookupPort("udp", portStr)
		if pErr != nil {
			return nil, nil, pErr
		}
		ips, lErr := net.DefaultResolver.LookupIPAddr(ctx, host)
		if lErr != nil {
			return nil, nil, lErr
		}
		targets := interleaveUDPAddrs(ips, port)
		if len(targets) == 0 {
			return nil, nil, fmt.Errorf("%w: no addresses for %q", ErrUnavailable, host)
		}
		tc := CloneTLS(tlsCfg, ALPN)
		if tc.ServerName == "" {
			tc.ServerName = host
		}
		return dialQUICAddrs(ctx, targets, tc)
	}
	qCfg := &quic.Config{
		EnableDatagrams:       true,
		MaxIncomingUniStreams: MaxIncomingUniStreams,
		MaxIdleTimeout:        15 * time.Second,
		KeepAlivePeriod:       5 * time.Second,
	}
	conn, err := quic.DialAddr(ctx, addr, CloneTLS(tlsCfg, ALPN), qCfg)
	if err != nil {
		return nil, nil, err
	}
	if !conn.ConnectionState().SupportsDatagrams.Remote {
		_ = conn.CloseWithError(1, "datagrams not supported")
		return nil, nil, fmt.Errorf("%w: remote peer does not support QUIC datagrams", ErrUnavailable)
	}
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		_ = conn.CloseWithError(1, "open stream failed")
		return nil, nil, err
	}
	dgram := quicmedia.NewFlowDatagramSender(conn, quicmedia.FlowEphemeral)
	fc := NewQUICStreamConn(conn, stream, dgram, func() error {
		return conn.CloseWithError(0, "closed")
	})
	return NewClientConn(fc), conn, nil
}

// DialTCP opens a TLS/TCP connection with ALPN "stream-sfu-v2".
func DialTCP(ctx context.Context, addr string, tlsCfg *tls.Config) (*ClientConn, error) {
	d := &tls.Dialer{Config: CloneTLS(tlsCfg, ALPN)}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	tc := conn.(*tls.Conn)
	if tcp, ok := tc.NetConn().(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	if tc.ConnectionState().NegotiatedProtocol != ALPN {
		_ = tc.Close()
		return nil, fmt.Errorf("piccolo: server negotiated %q, want %q", tc.ConnectionState().NegotiatedProtocol, ALPN)
	}
	return NewClientConn(NewTCPConn(tc)), nil
}

type boundedHandshakeConn struct {
	net.Conn
	mu        sync.Mutex
	remaining int64
	unlimited bool
}

func (b *boundedHandshakeConn) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.unlimited {
		b.mu.Unlock()
		return b.Conn.Read(p)
	}
	rem := b.remaining
	b.mu.Unlock()
	if rem <= 0 {
		return 0, fmt.Errorf("piccolo: ws handshake response exceeds %d bytes", maxWSHandshakeBytes)
	}
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := b.Conn.Read(p)
	b.mu.Lock()
	b.remaining -= int64(n)
	b.mu.Unlock()
	return n, err
}

func (b *boundedHandshakeConn) liftLimit() {
	b.mu.Lock()
	b.unlimited = true
	b.mu.Unlock()
}

// DialWS opens a binary WebSocket (ws:// or wss://) connection using gobwas/ws,
// bounding the HTTP upgrade response to maxWSHandshakeBytes before lifting the limit.
func DialWS(ctx context.Context, urlStr string, tlsCfg *tls.Config) (*ClientConn, error) {
	u, err := url.Parse(urlStr)
	if err != nil || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("%w: invalid ws URL %q", ErrInvalid, urlStr)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "ws" && scheme != "wss" {
		return nil, fmt.Errorf("%w: unsupported ws scheme %q", ErrInvalid, u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("%w: missing host in %q", ErrInvalid, urlStr)
	}
	port := u.Port()
	if port == "" {
		if scheme == "ws" {
			port = "80"
		} else {
			port = "443"
		}
	}
	addr := net.JoinHostPort(host, port)

	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	if scheme == "wss" {
		tc := CloneTLS(tlsCfg, "http/1.1")
		if tc.ServerName == "" {
			tc.ServerName = host
		}
		tconn := tls.Client(conn, tc)
		if err := tconn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = tconn
	}

	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	var dlMu sync.Mutex
	upgradeDone := false
	stop := context.AfterFunc(ctx, func() {
		dlMu.Lock()
		if !upgradeDone {
			_ = conn.SetDeadline(time.Unix(1, 0))
		}
		dlMu.Unlock()
	})
	bw := &boundedHandshakeConn{Conn: conn, remaining: maxWSHandshakeBytes}
	d := ws.Dialer{}
	br, _, err := d.Upgrade(bw, u)
	bw.liftLimit()
	stop()
	dlMu.Lock()
	upgradeDone = true
	if err == nil {
		_ = conn.SetDeadline(time.Time{})
	}
	dlMu.Unlock()
	if err != nil {
		if br != nil {
			ws.PutReader(br)
		}
		_ = conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}

	var r *bufio.Reader
	if br != nil {
		if n := br.Buffered(); n > 0 {
			rem := make([]byte, n)
			if _, rErr := io.ReadFull(br, rem); rErr != nil {
				ws.PutReader(br)
				_ = conn.Close()
				return nil, rErr
			}
			r = bufio.NewReaderSize(io.MultiReader(bytes.NewReader(rem), conn), 8192)
		}
		ws.PutReader(br)
	}
	return NewClientConn(newGobwasWSConnWithTransport(conn, r, ws.StateClientSide, scheme)), nil
}
