package piccolo

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

type fakeBidiStream struct {
	r *io.PipeReader
	w *io.PipeWriter
}

func (s *fakeBidiStream) Read(p []byte) (int, error)       { return s.r.Read(p) }
func (s *fakeBidiStream) Write(p []byte) (int, error)      { return s.w.Write(p) }
func (s *fakeBidiStream) Close() error                     { return s.w.Close() }
func (s *fakeBidiStream) SetReadDeadline(time.Time) error  { return nil }
func (s *fakeBidiStream) SetWriteDeadline(time.Time) error { return nil }
func (s *fakeBidiStream) CancelRead(quic.StreamErrorCode)  { _ = s.r.Close() }
func (s *fakeBidiStream) CancelWrite(quic.StreamErrorCode) { _ = s.w.Close() }

type fakeUniSendStream struct {
	buf    bytes.Buffer
	closed bool
}

func (s *fakeUniSendStream) Write(p []byte) (int, error)      { return s.buf.Write(p) }
func (s *fakeUniSendStream) Close() error                     { s.closed = true; return nil }
func (s *fakeUniSendStream) SetWriteDeadline(time.Time) error { return nil }
func (s *fakeUniSendStream) CancelWrite(quic.StreamErrorCode) { s.closed = true }

type fakeUniSession struct {
	ctx  context.Context
	sent *fakeUniSendStream
}

func (s *fakeUniSession) Context() context.Context { return s.ctx }
func (s *fakeUniSession) AcceptUniStream(context.Context) (UniReceiveStream, error) {
	return nil, io.EOF
}

func (s *fakeUniSession) OpenUniStreamSync(context.Context) (UniSendStream, error) {
	s.sent = &fakeUniSendStream{}
	return s.sent, nil
}

type fakeEphemeralSender struct {
	sent [][]byte
}

func (f *fakeEphemeralSender) SendDatagram(frame []byte) error {
	f.sent = append(f.sent, append([]byte(nil), frame...))
	return nil
}

func TestStreamConnAndUniStreamSession(t *testing.T) {
	ar, bw := io.Pipe()
	br, aw := io.Pipe()
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443}
	dgram := &fakeEphemeralSender{}
	a := NewStreamConn(&fakeBidiStream{r: ar, w: aw}, "webtransport", addr, dgram, nil)
	b := NewStreamConn(&fakeBidiStream{r: br, w: bw}, "quic", addr, nil, nil)
	t.Cleanup(func() {
		_ = a.Close()
		_ = b.Close()
	})
	require.Equal(t, "webtransport", a.(interface{ Transport() string }).Transport())
	require.Equal(t, addr, a.(interface{ RemoteAddr() net.Addr }).RemoteAddr())
	require.NoError(t, a.(EphemeralSender).SendDatagram([]byte{0x42}))
	require.Equal(t, [][]byte{{0x42}}, dgram.sent)
	require.NotNil(t, a.(interface{ Unwrap() ReliableConn }).Unwrap())
	require.Nil(t, NewQUICUniSession(nil))
	_, hasUni := a.(interface{ UnwrapUniSession() UniStreamSession })
	require.False(t, hasUni)

	msg := []byte{0x02, 0x10, 0x20, 0x30}
	errCh := make(chan error, 1)
	go func() {
		errCh <- a.WriteFrame(context.Background(), msg)
	}()
	got, err := b.ReadFrame(context.Background(), nil)
	require.NoError(t, err)
	require.NoError(t, <-errCh)
	require.Equal(t, msg, got)

	sess := &fakeUniSession{ctx: context.Background()}
	uniFrame := []byte{FrameClientEvent, 1, 'x', 2}
	require.NoError(t, WriteUniStreamFrame(context.Background(), sess, uniFrame))
	require.NotNil(t, sess.sent)
	require.True(t, sess.sent.closed)
	require.Equal(t, uniFrame, sess.sent.buf.Bytes())
}
