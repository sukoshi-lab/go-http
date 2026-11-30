package controller

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"golang.org/x/net/http2"
)

func NewController(c net.Conn) *Controller {
	conn := &Controller{
		Conn: c,
		done: make(chan struct{}),
	}
	conn.settingsMixin = newSettingsMixin()
	conn.hpackMixin.init(conn)
	conn.framerMixin.init(conn)
	conn.pingMixin.init(conn)
	conn.on[http2.FrameGoAway] = func(f http2.Frame) {
		frame := f.(*http2.GoAwayFrame)

		conn.doneOnce.Do(func() {
			debug := frame.DebugData()
			reason := &ReasonGoAway{
				code:   frame.ErrCode,
				debug:  make([]byte, len(debug)),
				remote: true,
			}
			copy(reason.debug, debug)
			conn.doneReason = reason
			atomic.StoreUint32(&conn.state, uint32(StateDraining))
			close(conn.done)
			if conn.onRemoteGoAway != nil {
				conn.onRemoteGoAway(frame.LastStreamID, frame.ErrCode)
			}
		})
	}
	return conn
}

// State is the connection state machine: new -> handshaking -> active ->
// draining (a GOAWAY was sent or received) -> closed.
type State uint32

const (
	StateNew State = iota
	StateHandshaking
	StateActive
	StateDraining
	StateClosed
)

// Controller holds the same purpose as [golang.org/x/net/http.ClientConn], yet it
// couples with net/http.Transport deeply, so we are re-implementing it.
//
// Controller implements *connection level* flow control, ping/pong,
// settings for both sides, and maintains connection state
type Controller struct {
	net.Conn

	// closing is a boolean value that instructs the consumer to stop,
	// must be read from and written to atomically
	closing uint32
	state   uint32

	done       chan struct{}
	doneOnce   sync.Once
	doneReason error

	framerMixin
	hpackMixin
	pingMixin

	settingsMixin

	on [20]func(http2.Frame) // frame types

	onAfterHandshake []func()
	onRemoteGoAway   func(lastStreamID uint32, errCode http2.ErrCode)
	onClose          func(error)
}

// GoAway actively sends GOAWAY to remote peer.
// It must not be called by [Controller] after handshake,
// but should be called by [h2c.Conn] instead
func (c *Controller) GoAway(lastStreamID uint32, code http2.ErrCode) (err error) {
	return c.GoAwayDebug(lastStreamID, code, nil)
}

// GoAwayDebug actively sends GOAWAY to remote peer with debug info.
// It must not be called by [Controller] after handshake,
// but should be called by [h2c.Conn] instead
func (c *Controller) GoAwayDebug(lastStreamID uint32, code http2.ErrCode, debug []byte) (err error) {
	err = ErrMultipleGoAway
	c.doneOnce.Do(func() {
		c.doneReason = &ReasonGoAway{code: code, debug: debug, remote: false}
		atomic.StoreUint32(&c.state, uint32(StateClosed))
		close(c.done)
		err = c.WriteGoAway(lastStreamID, code, debug)
		atomic.StoreUint32(&c.closing, 1)
		c.Conn.Close()
		if c.onClose != nil {
			c.onClose(c.doneReason)
		}
	})
	return
}

// Valid returns error if connection is no longer available
func (c *Controller) Valid() error {
	select {
	case <-c.done:
		if c.doneReason == nil {
			return ErrReasonNil
		}
		return c.doneReason
	default:
	}
	return nil
}

// Handshake performs PRI handshake on the underlying [net.Conn]
func (c *Controller) Handshake() error {
	atomic.StoreUint32(&c.state, uint32(StateHandshaking))
	if _, err := io.WriteString(c.Conn, http2.ClientPreface); err != nil {
		atomic.StoreUint32(&c.state, uint32(StateClosed))
		return err
	}

	if err := c.advertiseSettings(c); err != nil {
		return err
	}
	// The server connection preface consists of a potentially empty SETTINGS frame
	// that MUST be the first frame the server sends in the HTTP/2 connection.
	// https://datatracker.ietf.org/doc/html/rfc9113#section-3.4-6
	f, err := c.ReadFrame()
	if err != nil {
		atomic.StoreUint32(&c.state, uint32(StateClosed))
		c.doneOnce.Do(func() {
			c.doneReason = err // TODO: wrap err
			close(c.done)
		})
		return err
	}
	if f.Header().Type == http2.FrameSettings {
		c.on[http2.FrameSettings](f)
	} else {
		_ = c.GoAway(0, http2.ErrCodeProtocol)
		return errors.New("connection error, first frame sent by server not settings")
	}
	for _, f := range c.onAfterHandshake {
		f()
	}

	// successful handshake
	atomic.StoreUint32(&c.state, uint32(StateActive))
	go c.consumer()
	return nil
}

// State returns the current connection state.
func (c *Controller) State() State {
	return State(atomic.LoadUint32(&c.state))
}

// Close closes the underlying connection and marks the controller closed.
func (c *Controller) Close() error {
	atomic.StoreUint32(&c.state, uint32(StateClosed))
	return c.Conn.Close()
}

// Upgrade performs HTTP1 Upgrade to h2c on the underlying [net.Conn]
// GET / HTTP/1.1
// Host: example.com
// Conn: Upgrade, HTTP2-Settings
// Upgrade: h2c
// HTTP2-Settings: <base64url encoding of HTTP/2 SETTINGS payload>
func (c *Controller) Upgrade(host string) error {
	panic("unimplemented")
}

// Close on *Framer should try to gracefully shutdown the underlying connection asynchronously
func (c *Controller) WaitAndClose() error {
	panic("unimplemented")
}

func (c *Controller) consumer() error {
	for atomic.LoadUint32(&c.closing) == 0 {
		f, err := c.ReadFrame()
		if err != nil {
			var cerr http2.ConnectionError
			if errors.As(err, &cerr) {
				// RFC 9113 Section 5.4.1: report a connection error with GOAWAY
				// and close the connection.
				_ = c.GoAway(0, http2.ErrCode(cerr))
			} else {
				c.doneOnce.Do(func() {
					c.doneReason = err
					close(c.done)
				})
				atomic.StoreUint32(&c.state, uint32(StateClosed))
				_ = c.Conn.Close()
				if c.onClose != nil {
					c.onClose(err)
				}
			}
			return err
		}
		if on := c.on[f.Header().Type]; on != nil {
			on(f)
		}
	}
	return nil
}

func (c *Controller) OnStreamReset(cb func(*http2.RSTStreamFrame)) {
	c.on[http2.FrameRSTStream] = func(f http2.Frame) {
		cb(f.(*http2.RSTStreamFrame))
	}
}

func (c *Controller) OnData(cb func(*http2.DataFrame)) {
	c.on[http2.FrameData] = func(f http2.Frame) {
		cb(f.(*http2.DataFrame))
	}
}

func (c *Controller) OnHeader(cb func(*http2.MetaHeadersFrame)) {
	c.on[http2.FrameHeaders] = func(f http2.Frame) {
		if f, ok := f.(*http2.MetaHeadersFrame); ok {
			cb(f)
			return
		}
		panic("unexpected frame, framer should return meta headers frame")
	}
}

func (c *Controller) OnWindowUpdate(cb func(*http2.WindowUpdateFrame)) {
	c.on[http2.FrameWindowUpdate] = func(f http2.Frame) {
		cb(f.(*http2.WindowUpdateFrame))
	}
}

func (c *Controller) OnSettings(cb func(*http2.SettingsFrame)) {
	c.on[http2.FrameSettings] = func(f http2.Frame) {
		cb(f.(*http2.SettingsFrame))
	}
}

func (c *Controller) OnAfterHandshake(cb func()) {
	c.onAfterHandshake = append(c.onAfterHandshake, cb)
}

func (c *Controller) OnRemoteGoAway(cb func(lastStreamID uint32, errCode http2.ErrCode)) {
	c.onRemoteGoAway = cb
}

// OnClose registers a callback invoked when the connection is torn down.
func (c *Controller) OnClose(cb func(error)) {
	c.onClose = cb
}
