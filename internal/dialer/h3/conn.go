// Package h3 implements the HTTP/3 connection over QUIC.
package h3

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"sync/atomic"

	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
	"golang.org/x/net/quic"
)

type connState uint32

const (
	connStateNew connState = iota
	connStateActive
	connStateClosed
)

var (
	ErrConnNotReady = errors.New("h3: connection not ready")
	ErrConnClosed   = errors.New("h3: connection closed")
)

type Conn struct {
	ep   *quic.Endpoint
	conn *quic.Conn
	ctrl *quic.Stream

	state uint32
}

// Dial opens a QUIC connection to addr and negotiates ALPN h3.
func Dial(ctx context.Context, addr string, tlsConfig *tls.Config) (*Conn, error) {
	ep, err := quic.Listen("udp", "0.0.0.0:0", nil)
	if err != nil {
		return nil, err
	}
	conn, err := ep.Dial(ctx, "udp", addr, &quic.Config{TLSConfig: tlsConfig})
	if err != nil {
		ep.Close(context.Background())
		return nil, err
	}
	return &Conn{ep: ep, conn: conn}, nil
}

// Setup opens the control stream and sends SETTINGS. It also starts reading
// the peer's unidirectional streams.
func (c *Conn) Setup(ctx context.Context) error {
	ctrl, err := c.conn.NewSendOnlyStream(ctx)
	if err != nil {
		return err
	}
	settings := appendSettings(nil)
	var buf []byte
	buf = appendVarint(buf, streamControl)
	buf = appendVarint(buf, frameSettings)
	buf = appendVarint(buf, uint64(len(settings)))
	buf = append(buf, settings...)
	if _, err := ctrl.Write(buf); err != nil {
		return err
	}
	if err := ctrl.Flush(); err != nil {
		return err
	}
	c.ctrl = ctrl
	atomic.StoreUint32(&c.state, uint32(connStateActive))
	go c.acceptStreams()
	return nil
}

func (c *Conn) acceptStreams() {
	for {
		st, err := c.conn.AcceptStream(context.Background())
		if err != nil {
			return
		}
		if !st.IsReadOnly() {
			// a client does not accept requests
			st.Reset(0)
			continue
		}
		go c.handleUniStream(st)
	}
}

func (c *Conn) handleUniStream(st *quic.Stream) {
	typ, err := readVarint(st)
	if err != nil {
		return
	}
	if typ != streamControl {
		// QPACK streams are empty: SETTINGS advertises a zero table capacity.
		io.Copy(io.Discard, st)
		return
	}
	for {
		_, length, err := readFrameHeader(st)
		if err != nil {
			return
		}
		if err := discard(st, length); err != nil {
			return
		}
	}
}

// Session implements [netpool.Conn]: it returns an idle stream that holds the
// pool slot until the exchange on it ends.
func (c *Conn) Session(_ context.Context, slot netpool.Session) (netpool.Session, error) {
	switch connState(atomic.LoadUint32(&c.state)) {
	case connStateNew:
		return nil, ErrConnNotReady
	case connStateClosed:
		return nil, ErrConnClosed
	}
	return &Stream{Conn: c, slot: slot}, nil
}

// Do runs one exchange on a new QUIC stream.
func (s *Stream) Do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	switch connState(atomic.LoadUint32(&s.Conn.state)) {
	case connStateNew:
		return ErrConnNotReady
	case connStateClosed:
		return ErrConnClosed
	}
	st, err := s.conn.NewStream(ctx)
	if err != nil {
		s.Release(true)
		return err
	}
	s.st, s.resp, s.reqMethod = st, resp, req.Method
	if err := s.do(ctx, req, resp); err != nil {
		s.finish()
		return err
	}
	return nil
}

// Release implements [netpool.Session] for a stream that never reached an
// exchange.
func (s *Stream) Release(close bool) (reused bool, err error) {
	if s.slot == nil {
		return false, nil
	}
	slot := s.slot
	s.slot = nil
	return slot.Release(close)
}

// Close closes the QUIC connection and its endpoint.
func (c *Conn) Close() error {
	atomic.StoreUint32(&c.state, uint32(connStateClosed))
	c.conn.Close()
	return c.ep.Close(context.Background())
}
