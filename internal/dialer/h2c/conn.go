// Package h2c implements the HTTP/2 connection: streams, flow control, the
// frame read loop, and the request/response header mapping done per stream.
package h2c

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/sukoshi-lab/go-http/internal/dialer/h2c/controller"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
	"golang.org/x/net/http2"
)

var (
	_ netpool.Conn    = (*Conn)(nil)
	_ netpool.Session = (*Conn)(nil)
	_ http.Conn       = (*Conn)(nil)
)

var (
	ErrConnNotReady = errors.New("h2c: connection not ready")
	ErrConnClosed   = errors.New("h2c: connection closed")
)

func NewConn(c net.Conn) *Conn {
	ctrl := controller.NewController(c)
	conn := &Conn{
		Conn:          c,
		controller:    ctrl,
		lastStreamID:  -1, /* step up by 2 */
		activeStreams: make(map[uint32]*Stream),
		inflow:        &inflow{}, // TODO: support configure custom flow ctrl
		outflow:       &outflow{},
	}
	conn.condOutflow.L = &sync.Mutex{}

	conn.condActive = sync.NewCond(&conn.muActive)
	ctrl.OnHeader(func(frame *http2.MetaHeadersFrame) {
		conn.withStream(frame.StreamID, func(active *Stream) error {
			active.chanHeaders <- frame
			if frame.StreamEnded() {
				active.respWriter.Close() // no body
				active.CloseWithError(nil)
			}
			return nil
		})
	})
	ctrl.OnData(func(frame *http2.DataFrame) {
		if !conn.inflow.CheckAndPay(frame.Length) {
			conn.GoAway(http2.ErrCodeFlowControl)
			return
		}
		data := frame.Data()
		pad := frame.Length - uint32(len(data))
		conn.muActive.RLock()
		active := conn.activeStreams[frame.StreamID]
		conn.muActive.RUnlock()
		if !active.Valid() {
			// the stream is gone (e.g. the caller closed the body): hand the
			// connection window back and tell the peer to stop sending.
			if inc := conn.inflow.Refund(frame.Length); inc != 0 {
				ctrl.WriteWindowUpdate(0, inc)
			}
			ctrl.WriteRSTStream(frame.StreamID, http2.ErrCodeStreamClosed)
			return
		}
		conn.withStream(frame.StreamID, func(active *Stream) error {
			if !active.inflow.CheckAndPay(frame.Length) {
				// the connection window was already paid for this frame; give
				// it back before dropping the stream
				if inc := conn.inflow.Refund(frame.Length); inc != 0 {
					ctrl.WriteWindowUpdate(0, inc)
				}
				active.Reset(http2.ErrCodeFlowControl, false)
				return nil
			}
			// both windows were paid for the entire frame, including padding;
			// hand back what was consumed so the peer can send more.
			refund := func(sz uint32) {
				if inc := conn.inflow.Refund(sz); inc != 0 {
					ctrl.WriteWindowUpdate(0, inc)
				}
				if inc := active.inflow.Refund(sz); inc != 0 {
					ctrl.WriteWindowUpdate(frame.StreamID, inc)
				}
			}
			refund(pad)
			read := 0
			for read != len(data) {
				n, err := active.respWriter.Write(data[read:])
				read += n
				refund(uint32(n))
				if err != nil {
					refund(uint32(len(data) - read))
					return err
				}
			}
			if frame.StreamEnded() {
				active.respWriter.Close()
				active.CloseWithError(nil)
			}
			return nil
		})
	})
	ctrl.OnStreamReset(func(frame *http2.RSTStreamFrame) {
		if frame.ErrCode != http2.ErrCodeNo {
			conn.withStream(frame.StreamID, func(active *Stream) error {
				return active.Reset(frame.ErrCode, true)
			})
		}
	})
	ctrl.OnRemoteGoAway(func(u uint32, err http2.ErrCode) {
		conn.muActive.Lock()
		for id, stream := range conn.activeStreams {
			if id > u {
				stream.Reset(err, true)
				delete(conn.activeStreams, id)
			}
		}
		conn.muActive.Unlock()
	})
	ctrl.OnSettings(func(sf *http2.SettingsFrame) {
		if sf.IsAck() {
			// TODO: activate pending self settings
			return
		}
		done, err := ctrl.UpdatePeerSettings(sf, func(s http2.SettingID, old, new uint32) {
			if s == http2.SettingInitialWindowSize {
				// rfc9113 6.9.2
				conn.condOutflow.L.Lock() // prevent frame writes until after ack is written
				delta := new - old
				conn.muActive.Lock()
				for _, stream := range conn.activeStreams {
					stream.outflow.Refund(delta)
				}
				conn.muActive.Unlock()
				conn.condOutflow.L.Unlock()
				conn.condOutflow.Broadcast()
			}
		})
		defer done() // holding write lock, can read settings after ack is written and actions done
		if err != nil {
			var cerr http2.ConnectionError
			var code = http2.ErrCodeProtocol
			if errors.As(err, &cerr) {
				code = http2.ErrCode(cerr)
			}
			conn.GoAwayDebug(code, []byte("received invalid settings frame"))
			return
		}

		_ = ctrl.WriteSettingsAck()
	})

	// RFC 9113 Section 6.9.2: the connection flow-control window starts at
	// 65535 and only grows through WINDOW_UPDATE. SETTINGS_INITIAL_WINDOW_SIZE
	// applies to the streams opened on the connection, not to the connection.
	conn.inflow.ResetInitialBalance(initialConnectionWindow)
	iw, done := ctrl.UsePeerSetting(http2.SettingInitialWindowSize)
	conn.outflow.Refund(iw)
	done()
	ctrl.OnAfterHandshake(func() {
	})
	ctrl.OnWindowUpdate(func(frame *http2.WindowUpdateFrame) {
		conn.condOutflow.L.Lock()
		defer conn.condOutflow.L.Unlock()
		if frame.StreamID == 0 {
			if !conn.outflow.Refund(frame.Increment) {
				conn.GoAway(http2.ErrCodeFlowControl)
			}
		} else {
			conn.withStream(frame.StreamID, func(s *Stream) error {
				if !s.outflow.Refund(frame.Increment) {
					s.Reset(http2.ErrCodeFlowControl, false)
				}
				return nil
			})
		}
		conn.condOutflow.Broadcast()
	})
	return conn
}

type Conn struct {
	net.Conn

	inflow  InflowCtrl
	outflow OutflowCtrl

	condOutflow sync.Cond

	controller   *controller.Controller
	lastStreamID int32

	activeStreams map[uint32]*Stream
	muActive      sync.RWMutex
	condActive    *sync.Cond

	muNewStream sync.Mutex // should be held when assigning a new stream ID

	slot netpool.Session // pool lease for the next exchange
}

// Setup implements [netpool.Conn]: it writes the client preface, performs the
// settings handshake and starts the frame read loop.
func (c *Conn) Setup(ctx context.Context) error {
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			c.Conn.Close()
		case <-stop:
		}
	}()
	return c.controller.Handshake()
}

// withStream must be executed only by frame read loop synchronously
func (c *Conn) withStream(streamID uint32, f func(*Stream) error) {
	c.muActive.RLock()
	active := c.activeStreams[streamID]
	c.muActive.RUnlock()

	if !active.Valid() {
		c.controller.WriteRSTStream(streamID, http2.ErrCodeStreamClosed)
	} else if err := f(active); err != nil {
		active.Reset(http2.ErrCodeInternal, false)
	}
}

// Session implements [netpool.Conn]: it binds the pool slot to the connection
// and returns the connection for the caller to run an exchange on.
func (c *Conn) Session(_ context.Context, slot netpool.Session) (netpool.Session, error) {
	c.slot = slot
	return c, nil
}

// Do runs one exchange as a new stream on the connection. The exchange state
// lives in the stream, not on the connection.
func (c *Conn) Do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	switch c.controller.State() {
	case controller.StateNew, controller.StateHandshaking:
		return ErrConnNotReady
	case controller.StateDraining, controller.StateClosed:
		c.Release(true)
		if err := c.controller.Valid(); err != nil {
			return err
		}
		return ErrConnClosed
	}
	r, w := io.Pipe()
	s := &Stream{
		Conn:        c,
		slot:        c.slot,
		chanHeaders: make(chan *http2.MetaHeadersFrame),
		done:        make(chan struct{}),

		respReader: r, respWriter: w,

		inflow: &inflow{}, outflow: &outflow{},
	}
	c.slot = nil
	if err := s.do(ctx, req, resp); err != nil {
		return err
	}
	// the body is read after Do returns; canceling ctx resets the stream
	go func() {
		select {
		case <-ctx.Done():
			if s.Valid() {
				s.Reset(http2.ErrCodeCancel, false)
			}
		case <-s.done:
		}
	}()
	return nil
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

func (c *Conn) ReleaseStreamID(s *Stream) {
	c.muActive.Lock()
	delete(c.activeStreams, s.streamID)
	c.muActive.Unlock()
	c.condActive.Signal()
}

func (c *Conn) AssignStreamID(ctx context.Context, s *Stream) (sid uint32, writtenHeaders func(), err error) {
	c.muActive.Lock()
	maxConcStreams, done := c.controller.UsePeerSetting(http2.SettingMaxConcurrentStreams)
	for len(c.activeStreams) >= int(maxConcStreams) {
		done()
		if err := ctx.Err(); err != nil {
			c.muActive.Unlock()
			return 0, nil, err
		}
		c.condActive.Wait()
		maxConcStreams, done = c.controller.UsePeerSetting(http2.SettingMaxConcurrentStreams)
	}
	c.muNewStream.Lock()
	s.streamID = uint32(atomic.AddInt32(&c.lastStreamID, 2))
	atomic.StoreUint32(&s.state, uint32(streamStateOpen))
	// TODO: check streamid inside 2^31 and match connection setting
	c.activeStreams[s.streamID] = s
	c.muActive.Unlock()
	done()
	pwnd, done := s.controller.UsePeerSetting(http2.SettingInitialWindowSize)
	s.outflow.Refund(pwnd)
	done()
	swnd, done := s.controller.UseSelfSetting(http2.SettingInitialWindowSize)
	s.inflow.ResetInitialBalance(swnd) // should be always valid
	done()
	return s.streamID, c.muNewStream.Unlock, nil
}

func (c *Conn) Close() error {
	return c.controller.Close()
}

func (c *Conn) GoAway(code http2.ErrCode) error {
	return c.controller.GoAway(uint32(atomic.LoadInt32(&c.lastStreamID)), code)
}

func (c *Conn) GoAwayDebug(code http2.ErrCode, debug []byte) error {
	return c.controller.GoAwayDebug(uint32(atomic.LoadInt32(&c.lastStreamID)), code, debug)
}

// ShouldProcess checks if stream should be retried on a new connection
// if some error occurred
func (c *Conn) ShouldProcess(streamID uint32) bool {
	if c.controller.Valid() == nil {
		return true
	}
	return uint32(atomic.LoadInt32(&c.lastStreamID)) >= streamID
}
