// Package http1 implements the HTTP/1.1 connection: the connection state
// machine, the per-connection write and read loops, and the message syntax
// written to and read from the wire.
package http1

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/sukoshi-lab/go-http/internal/dialer/http1/chunked"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
)

var (
	_ netpool.Conn    = (*Conn)(nil)
	_ netpool.Session = (*Conn)(nil)
	_ http.Conn       = (*Conn)(nil)
)

// Connection states. A connection moves idle -> active -> idle for a
// keep-alive exchange, or active -> broken on an I/O error, or to closed when
// the pool discards it or the response asked for it.
type connState uint32

const (
	connStateNew connState = iota
	connStateIdle
	connStateActive
	connStateBroken
	connStateClosed
)

var (
	ErrConnClosed = errors.New("http1: connection closed")
	ErrConnBroken = errors.New("http1: connection broken")
	ErrConnBusy   = errors.New("http1: connection busy")
)

// Session states. A session is created for one exchange, written, read, then
// streams its body until the caller closes it.
type sessionState uint32

const (
	sessionStateNew sessionState = iota
	sessionStateWriting
	sessionStateReading
	sessionStateBody
	sessionStateClosed
)

var ErrSessionClosed = errors.New("http1: session closed")

type Session struct {
	Sess netpool.Session // could be nil if connection is not a session, e.g. proxy dial
	c    *Conn

	req  *http.PreparedRequest
	resp *http.Response

	needClose bool
	reader    io.Reader
	readraw   bool
	remaining int64

	doneCh chan error // doneCh

	closed    chan struct{}
	closeOnce sync.Once
	state     uint32
}

func (s *Session) do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	s.req, s.resp = req, resp
	s.doneCh = make(chan error, 1)
	s.closed = make(chan struct{})
	atomic.StoreUint32(&s.state, uint32(sessionStateWriting))

	select {
	case s.c.wloop <- s:
		select {
		case err := <-s.doneCh:
			return err
		case <-ctx.Done():
			s.c.Close() // abort the loops
			return ctx.Err()
		}
	case <-ctx.Done():
		s.Release(true)
		return ctx.Err()
	}
}

// close stops the context watcher started by [Conn.Do].
func (s *Session) close() {
	if s.closed == nil {
		return
	}
	s.closeOnce.Do(func() { close(s.closed) })
}

// writeRequest writes the request to the connection.
func (s *Session) writeRequest() error {
	body, err := s.req.GetBody()
	if err != nil {
		return err
	}
	defer body.Close() // request body is ALWAYS closed

	if body != http.NoBody && s.req.ContentLength == -1 {
		s.req.Header.Set("Transfer-Encoding", "chunked")
	}
	if err := writeHeader(s.c.Conn, s.req); err != nil {
		return err
	}
	if body == http.NoBody {
		return nil
	}
	if s.req.ContentLength == -1 {
		cw := chunked.NewChunkedWriter(s.c.Conn)
		if _, err := io.Copy(cw, body); err != nil {
			return err
		}
		return cw.CloseWithTrailer(nil)
	}
	n, err := io.Copy(s.c.Conn, body)
	if err != nil {
		return err
	}
	if n != s.req.ContentLength {
		return io.ErrShortWrite
	}
	return nil
}

// readResponse reads the response head from the connection and frames its
// body. The request is needed for the framing rules of HEAD and CONNECT.
func (s *Session) readResponse() error {
	var err error
	s.needClose, err = readResponseHeader(s.c.Reader, s.req, s.resp)
	if err != nil {
		return err
	}
	s.remaining = s.resp.ContentLength
	switch {
	case s.resp.TransferEncoding != "":
		s.reader = chunked.NewChunkedReader(s.c.Reader)
	case s.resp.ContentLength > 0:
		s.readraw = true
	case s.resp.ContentLength == 0:
		s.reader = http.NoBody
	default: // no declared length: the body ends when the connection closes
		s.reader = s.c.Reader
	}
	s.resp.Body = s
	return nil
}

func (s *Session) Read(buf []byte) (read int, err error) {
	if sessionState(atomic.LoadUint32(&s.state)) == sessionStateClosed {
		return 0, ErrSessionClosed
	}
	if s.remaining == 0 {
		return 0, io.EOF
	}
	if s.remaining > 0 && s.remaining < int64(len(buf)) {
		buf = buf[:s.remaining]
	}
	if s.readraw {
		read, err = s.ReadRaw(buf)
	} else {
		read, err = s.reader.Read(buf)
	}
	if s.remaining > 0 {
		s.remaining -= int64(read)
	}
	return
}

func (s *Session) ReadRaw(buf []byte) (read int, err error) {
	rem := s.c.Reader
	if n := rem.Buffered(); n != 0 {
		if n >= len(buf) {
			return rem.Read(buf)
		}
		read, err = rem.Read(buf[:n])
		if read != n || err != nil {
			panic("bufio.Read into buffer larger than b.Buffered() failed")
			// should not be here
		}
		if len(buf)-n < 32 { // existing bufio.Reader almost fills buf up
			return
		}
		buf = buf[n:]
	}
	n, err := s.c.Conn.Read(buf)
	return read + n, err
}

// Release returns the connection slot to the pool. The write and read loops
// use it when an exchange fails before its body is handed to the caller.
func (s *Session) Release(close bool) (reused bool, err error) {
	s.close()
	atomic.StoreUint32(&s.state, uint32(sessionStateClosed))
	if s.Sess == nil {
		return
	}
	reused, err = s.Sess.Release(close)
	s.Sess = nil
	return
}

// implements ReadCloser
func (s *Session) Close() (err error) {
	s.close()
	atomic.StoreUint32(&s.state, uint32(sessionStateClosed))
	if s.Sess != nil {
		if s.needClose {
			atomic.StoreUint32(&s.c.state, uint32(connStateClosed))
		} else {
			atomic.StoreUint32(&s.c.state, uint32(connStateIdle))
		}
		s.Sess.Release(s.needClose)
		s.Sess = nil
	}
	if s.needClose {
		err = s.c.Close()
	}
	return
}

type Conn struct {
	net.Conn
	Reader *bufio.Reader

	wloop, rloop chan *Session
	werr, rerr   error

	slot  netpool.Session // pool lease for the next exchange
	state uint32
}

// Session implements [netpool.Conn]: it binds the pool slot to the connection
// and returns the connection for the caller to run an exchange on.
func (c *Conn) Session(_ context.Context, slot netpool.Session) (netpool.Session, error) {
	switch connState(atomic.LoadUint32(&c.state)) {
	case connStateIdle:
		c.slot = slot
		return c, nil
	case connStateBroken:
		return nil, ErrConnBroken
	default:
		return nil, ErrConnClosed
	}
}

// Do runs one exchange on the connection. The exchange state lives in the
// session created here, not on the connection.
func (c *Conn) Do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	switch connState(atomic.LoadUint32(&c.state)) {
	case connStateIdle:
		if !atomic.CompareAndSwapUint32(&c.state, uint32(connStateIdle), uint32(connStateActive)) {
			return ErrConnBusy
		}
	case connStateActive:
		return ErrConnBusy
	case connStateBroken:
		return ErrConnBroken
	default:
		return ErrConnClosed
	}
	s := &Session{c: c, Sess: c.slot}
	c.slot = nil
	if err := s.do(ctx, req, resp); err != nil {
		return err
	}
	// the body is read after Do returns; canceling ctx aborts the connection
	go func() {
		select {
		case <-ctx.Done():
			c.Close()
		case <-s.closed:
		}
	}()
	return nil
}

// Close closes the underlying connection.
func (c *Conn) Close() error {
	atomic.StoreUint32(&c.state, uint32(connStateClosed))
	return c.Conn.Close()
}

// Release implements [netpool.Session] for a slot that never reached an
// exchange.
func (c *Conn) Release(close bool) (reused bool, err error) {
	if c.slot == nil {
		return false, nil
	}
	slot := c.slot
	c.slot = nil
	return slot.Release(close)
}

func (c *Conn) Setup(_ context.Context) error {
	atomic.StoreUint32(&c.state, uint32(connStateIdle))
	c.wloop = make(chan *Session)
	c.rloop = make(chan *Session)
	c.Reader = bufio.NewReader(c.Conn)
	go func() { // write request loop
		for {
			select {
			case s, ok := <-c.wloop:
				if !ok {
					// no more request are going out
					close(c.rloop)
					break
				}
				if c.werr != nil {
					s.doneCh <- fmt.Errorf("%w: %v", ErrConnBroken, c.werr)
					return
				}
				err := s.writeRequest()
				if err != nil {
					atomic.StoreUint32(&c.state, uint32(connStateBroken))
					c.werr = err
					s.Release(true)
					s.doneCh <- err
					return
				}
				atomic.StoreUint32(&s.state, uint32(sessionStateReading))
				c.rloop <- s
			}
		}
	}()
	go func() {
		for {
			select {
			case s, ok := <-c.rloop:
				if !ok {
					// no more responses are coming in
					return
				}
				if c.rerr != nil {
					s.doneCh <- fmt.Errorf("%w: %v", ErrConnBroken, c.rerr)
					return
				}
				err := s.readResponse()
				if err != nil {
					atomic.StoreUint32(&c.state, uint32(connStateBroken))
					c.rerr = err
					s.Release(true)
				} else {
					atomic.StoreUint32(&s.state, uint32(sessionStateBody))
				}
				s.doneCh <- err
			}
		}
	}()
	return nil
}
