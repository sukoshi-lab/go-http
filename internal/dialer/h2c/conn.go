// Package h2c implements the HTTP/2 connection: streams, flow control, the
// frame read loop, and the request/response header mapping done per stream.
package h2c

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"github.com/sukoshi-lab/go-http/internal/dialer/h2c/controller"
	"github.com/sukoshi-lab/go-http/internal/dialer/hdr"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
	"golang.org/x/net/http2"
)

var (
	_ netpool.Conn    = (*Conn)(nil)
	_ netpool.Session = (*Stream)(nil)
	_ http.Conn       = (*Stream)(nil)
)

var (
	ErrConnNotReady = errors.New("h2c: connection not ready")
	ErrConnClosed   = errors.New("h2c: connection closed")
	ErrConnBusy     = fmt.Errorf("h2c: %w", http.ErrConnBusy)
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
	maxConcStreams, done := ctrl.UsePeerSetting(http2.SettingMaxConcurrentStreams)
	conn.sessionQuota = int64(maxConcStreams)
	done()

	ctrl.OnHeader(func(frame *http2.MetaHeadersFrame) {
		if !conn.ownsStream(frame.StreamID) {
			conn.GoAway(http2.ErrCodeProtocol)
			return
		}
		conn.withStream(frame.StreamID, func(active *Stream) error {
			if active.dataSeen {
				// trailing header block (RFC 9113 Section 8.1)
				if active.resp.Trailer == nil {
					active.resp.Trailer = make(http.Header)
				}
				for _, hf := range frame.Fields {
					if len(hf.Name) > 0 && hf.Name[0] == ':' {
						active.Reset(http2.ErrCodeProtocol, false)
						return nil
					}
					if err := hdr.ValidField(hf.Name, hf.Value); err != nil {
						active.Reset(http2.ErrCodeProtocol, false)
						return nil
					}
					active.resp.Trailer.Add(hf.Name, hf.Value)
				}
				active.remoteClose()
				return nil
			}
			active.headersSeen = true
			active.chanHeaders <- frame
			if frame.StreamEnded() {
				active.remoteClose()
			}
			return nil
		})
	})
	ctrl.OnData(func(frame *http2.DataFrame) {
		if !conn.ownsStream(frame.StreamID) {
			conn.GoAway(http2.ErrCodeProtocol)
			return
		}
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
			if !active.headersSeen {
				// RFC 9113 Section 8.1.1: DATA before the response headers is an
				// extraneous frame.
				active.Reset(http2.ErrCodeProtocol, false)
				return nil
			}
			if !active.inflow.CheckAndPay(frame.Length) {
				// the connection window was already paid for this frame; give
				// it back before dropping the stream
				if inc := conn.inflow.Refund(frame.Length); inc != 0 {
					ctrl.WriteWindowUpdate(0, inc)
				}
				active.Reset(http2.ErrCodeFlowControl, false)
				return nil
			}
			active.dataSeen = true
			// padding is consumed immediately; data is credited as the caller reads
			active.consume(pad)
			if err := active.buf.Write(data); err != nil {
				active.consume(uint32(len(data)))
				return err
			}
			if frame.StreamEnded() {
				active.remoteClose()
			}
			return nil
		})
	})
	ctrl.OnStreamReset(func(frame *http2.RSTStreamFrame) {
		if !conn.ownsStream(frame.StreamID) {
			conn.GoAway(http2.ErrCodeProtocol)
			return
		}
		conn.muActive.RLock()
		active := conn.activeStreams[frame.StreamID]
		conn.muActive.RUnlock()
		if !active.Valid() {
			return // closed stream: RST_STREAM is ignored
		}
		if frame.ErrCode == http2.ErrCodeNo {
			active.CloseWithError(nil) // graceful close
			return
		}
		active.Reset(frame.ErrCode, true)
	})
	ctrl.OnClose(func(err error) {
		conn.closeStreams(err)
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
			if s == http2.SettingMaxConcurrentStreams {
				atomic.AddInt64(&conn.sessionQuota, int64(new)-int64(old))
			}
			if s == http2.SettingInitialWindowSize {
				// rfc9113 6.9.2
				conn.condOutflow.L.Lock() // no stream takes outflow while the windows move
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
		// RFC 9113 Section 6.5.3: "Once all values have been processed, the
		// recipient MUST immediately emit a SETTINGS frame with the ACK flag
		// set. Upon receiving a SETTINGS frame with the ACK flag set, the
		// sender of the altered settings can rely on the values from the
		// oldest unacknowledged SETTINGS frame having been applied."
		// Taking the write lock waited for every frame written under the old
		// values, and frames from here on read the new ones, so the ACK below
		// follows the old frames without holding the lock.
		done()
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
		// RFC 9113 Section 6.9: a zero increment is a stream error, and a
		// connection error for the connection window.
		if frame.Increment == 0 {
			if frame.StreamID == 0 {
				conn.GoAway(http2.ErrCodeProtocol)
			} else if conn.ownsStream(frame.StreamID) {
				conn.withStream(frame.StreamID, func(s *Stream) error {
					return s.Reset(http2.ErrCodeProtocol, false)
				})
			}
			return
		}
		if frame.StreamID != 0 && !conn.ownsStream(frame.StreamID) {
			conn.GoAway(http2.ErrCodeProtocol) // idle stream
			return
		}
		conn.condOutflow.L.Lock()
		defer conn.condOutflow.L.Unlock()
		if frame.StreamID == 0 {
			if !conn.outflow.Refund(frame.Increment) {
				conn.GoAway(http2.ErrCodeFlowControl)
			}
		} else {
			conn.muActive.RLock()
			active := conn.activeStreams[frame.StreamID]
			conn.muActive.RUnlock()
			if active.Valid() {
				if !active.outflow.Refund(frame.Increment) {
					active.Reset(http2.ErrCodeFlowControl, false)
				}
			}
			// a closed stream's WINDOW_UPDATE is ignored (RFC 9113 Section 6.9)
		}
		conn.condOutflow.Broadcast()
	})
	return conn
}

type Conn struct {
	// sessionQuota is how many more streams Session may hand out: the peer's
	// SETTINGS_MAX_CONCURRENT_STREAMS minus the streams not yet released,
	// negative once the peer lowers it below that. Accessed atomically; the
	// first field, so it is 64-bit aligned on 32-bit platforms.
	sessionQuota int64

	net.Conn

	inflow  InflowCtrl
	outflow OutflowCtrl

	condOutflow sync.Cond

	controller   *controller.Controller
	lastStreamID int32

	activeStreams map[uint32]*Stream
	muActive      sync.RWMutex

	muNewStream sync.Mutex // should be held when assigning a new stream ID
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
	if err := c.controller.Handshake(); err != nil {
		return err
	}
	// RFC 9113 Section 6.9.2: the connection receive window starts at 65535 and
	// only grows through WINDOW_UPDATE. Raise it to the stream window size so a
	// single stream is not capped by the connection window.
	c.inflow.ResetInitialBalance(initialConnectionWindow + connWindowIncrement)
	return c.controller.WriteWindowUpdate(0, connWindowIncrement)
}

// ownsStream reports whether id is a stream this client opened. A frame for
// any other stream is a connection error, except for frames that the RFC says
// to ignore on closed streams.
func (c *Conn) ownsStream(id uint32) bool {
	last := atomic.LoadInt32(&c.lastStreamID)
	return id != 0 && id%2 == 1 && last >= 0 && id <= uint32(last)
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

// Session implements [netpool.Conn]: it returns an idle stream that holds the
// pool slot until the exchange on it ends. It refuses with [ErrConnBusy] once
// the peer's SETTINGS_MAX_CONCURRENT_STREAMS streams are handed out.
func (c *Conn) Session(_ context.Context, slot netpool.Session) (netpool.Session, error) {
	if atomic.AddInt64(&c.sessionQuota, -1) < 0 {
		atomic.AddInt64(&c.sessionQuota, 1)
		return nil, ErrConnBusy
	}
	return &Stream{
		Conn:        c,
		slot:        slot,
		buf:         newStreamBuffer(),
		chanHeaders: make(chan *http2.MetaHeadersFrame, 1),
		done:        make(chan struct{}),

		inflow: &inflow{}, outflow: &outflow{},
	}, nil
}

// Do runs one exchange on the stream.
func (s *Stream) Do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	switch s.controller.State() {
	case controller.StateNew, controller.StateHandshaking:
		return ErrConnNotReady
	case controller.StateDraining, controller.StateClosed:
		s.Release(true)
		if err := s.controller.Valid(); err != nil {
			return err
		}
		return ErrConnClosed
	}
	s.resp = resp
	s.reqMethod = req.Method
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

// Release implements [netpool.Session]: it returns the pool slot once.
func (s *Stream) Release(close bool) (reused bool, err error) {
	if s.slot == nil {
		return false, nil
	}
	slot := s.slot
	s.slot = nil
	atomic.AddInt64(&s.Conn.sessionQuota, 1)
	return slot.Release(close)
}

func (c *Conn) ReleaseStreamID(s *Stream) {
	c.muActive.Lock()
	delete(c.activeStreams, s.streamID)
	c.muActive.Unlock()
}

// AssignStreamID gives s the next stream ID. Session keeps the open streams
// under the peer's SETTINGS_MAX_CONCURRENT_STREAMS, unless the peer lowered it
// after s was handed out; then s gets no ID and [ErrConnBusy] sends the
// request to another connection.
func (c *Conn) AssignStreamID(s *Stream) (sid uint32, writtenHeaders func(), err error) {
	c.muActive.Lock()
	maxConcStreams, done := c.controller.UsePeerSetting(http2.SettingMaxConcurrentStreams)
	if len(c.activeStreams) >= int(maxConcStreams) {
		done()
		c.muActive.Unlock()
		return 0, nil, ErrConnBusy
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

// closeStreams fails every active stream, so blocked body reads return.
func (c *Conn) closeStreams(err error) {
	c.muActive.Lock()
	streams := make([]*Stream, 0, len(c.activeStreams))
	for _, s := range c.activeStreams {
		streams = append(streams, s)
	}
	c.muActive.Unlock()
	for _, s := range streams {
		s.CloseWithError(err)
	}
}

func (c *Conn) Close() error {
	c.closeStreams(ErrConnClosed)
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
