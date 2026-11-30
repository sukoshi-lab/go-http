package h2c

import (
	"context"
	"io"
	"math"
	"sync"
	"sync/atomic"

	errs "github.com/sukoshi-lab/go-http/internal/dialer/h2c/errors"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
	"golang.org/x/net/http2"
)

// Stream states: idle until a stream ID is assigned, open while the exchange
// runs, then closed or reset.
type streamState uint32

const (
	streamStateIdle streamState = iota
	streamStateOpen
	streamStateHalfClosedLocal  // we sent END_STREAM
	streamStateHalfClosedRemote // the peer sent END_STREAM
	streamStateClosed
	streamStateReset
)

type Stream struct {
	*Conn
	inflow   InflowCtrl
	outflow  OutflowCtrl
	streamID uint32
	state    uint32

	slot netpool.Session // connection slot to return to the pool

	chanHeaders chan *http2.MetaHeadersFrame
	buf         *streamBuffer // frame read loop appends, caller reads

	resp        *http.Response
	reqMethod   string
	readLen     int64
	checked     bool
	headersSeen bool // frame read loop only
	dataSeen    bool // frame read loop only

	stateMu sync.Mutex
	rstOnce sync.Once

	doneReason error
	doneOnce   sync.Once

	done chan struct{} // either us or them reset the stream
}

func (s *Stream) Valid() bool {
	if s == nil {
		return false
	}
	switch streamState(atomic.LoadUint32(&s.state)) {
	case streamStateIdle, streamStateOpen, streamStateHalfClosedLocal, streamStateHalfClosedRemote:
		return true
	default:
		return false
	}
}

func (s *Stream) ID() uint32 {
	return s.streamID
}

// localClose records that the request ended with END_STREAM.
func (s *Stream) localClose() {
	s.stateMu.Lock()
	switch streamState(atomic.LoadUint32(&s.state)) {
	case streamStateOpen:
		atomic.StoreUint32(&s.state, uint32(streamStateHalfClosedLocal))
		s.stateMu.Unlock()
		return
	case streamStateHalfClosedRemote:
		atomic.StoreUint32(&s.state, uint32(streamStateClosed))
	}
	s.stateMu.Unlock()
	s.CloseWithError(nil)
}

// remoteClose records that the peer ended the stream. The response body ends
// immediately; the stream itself is released once both sides are done.
func (s *Stream) remoteClose() {
	s.buf.CloseWithError(nil)
	s.stateMu.Lock()
	switch streamState(atomic.LoadUint32(&s.state)) {
	case streamStateOpen:
		atomic.StoreUint32(&s.state, uint32(streamStateHalfClosedRemote))
		s.stateMu.Unlock()
		return
	case streamStateHalfClosedLocal:
		atomic.StoreUint32(&s.state, uint32(streamStateClosed))
	}
	s.stateMu.Unlock()
	s.CloseWithError(nil)
}

// Read reads the response body streamed from the connection. Credit for the
// consumed bytes goes back to the peer as flow-control window updates.
func (s *Stream) Read(p []byte) (int, error) {
	n, err := s.buf.Read(p)
	if n > 0 {
		s.readLen += int64(n)
		s.consume(uint32(n))
	}
	if err == io.EOF && !s.checked {
		s.checked = true
		if !s.contentLengthOK() {
			return n, errs.ErrContentLength.Stream(s.streamID)
		}
	}
	return n, err
}

// contentLengthOK checks the received body against the content-length header
// (RFC 9113 Section 8.1.1). Messages defined to have no content are exempt.
func (s *Stream) contentLengthOK() bool {
	if s.resp == nil || s.resp.ContentLength < 0 {
		return true
	}
	switch {
	case s.reqMethod == "HEAD":
		return true
	case s.resp.StatusCode/100 == 1, s.resp.StatusCode == 204, s.resp.StatusCode == 304:
		return true
	case s.reqMethod == "CONNECT" && s.resp.StatusCode/100 == 2:
		return true
	}
	return s.readLen == s.resp.ContentLength
}

// consume returns flow-control credit for data the caller read.
func (s *Stream) consume(n uint32) {
	if inc := s.inflow.Refund(n); inc != 0 {
		s.controller.WriteWindowUpdate(s.streamID, inc)
	}
	if inc := s.Conn.inflow.Refund(n); inc != 0 {
		s.controller.WriteWindowUpdate(0, inc)
	}
}

// Close closes the response body. A body closed before END_STREAM resets the
// stream so the peer stops sending.
func (s *Stream) Close() error {
	if s.Valid() {
		s.Reset(http2.ErrCodeCancel, false)
	}
	return s.CloseWithError(nil)
}

func (s *Stream) CloseWithError(err error) error {
	s.doneOnce.Do(func() {
		if streamState(atomic.LoadUint32(&s.state)) != streamStateReset {
			atomic.StoreUint32(&s.state, uint32(streamStateClosed))
		}
		s.doneReason = err
		close(s.done)
		s.Conn.ReleaseStreamID(s)
		s.buf.CloseWithError(err)
		// the stream can end on its own (END_STREAM), be reset by either side,
		// or be closed by the user; the slot goes back exactly once
		if s.slot != nil {
			slot := s.slot
			s.slot = nil
			_, _ = slot.Release(false)
		}
	})
	return nil
}

func (s *Stream) Reset(code http2.ErrCode, isReceived bool) (err error) {
	s.rstOnce.Do(func() {
		atomic.StoreUint32(&s.state, uint32(streamStateReset))
		if !isReceived {
			err = s.controller.WriteRSTStream(s.streamID, code)
			s.CloseWithError(errs.ErrStreamResetLocal(s.streamID, code))
		} else {
			s.CloseWithError(errs.ErrStreamResetRemote(s.streamID, code))
		}
	})
	return err
}

// TODO: maybe change this api
func (s *Stream) WriteHeaders(ctx context.Context, enumHeaders func(func(k, v string)), last bool) error {
	switch streamState(atomic.LoadUint32(&s.state)) {
	case streamStateClosed:
		return errs.ErrStreamClosed.Stream(s.streamID)
	case streamStateReset:
		return errs.ErrStreamReset.Stream(s.streamID)
	}
	return s.controller.EncodeHeaders(enumHeaders, func(data []byte) error {
		// below code consults x/net/http2 func (cc *ClientConn) writeHeaders()

		first := true // first frame written (HEADERS is first, then CONTINUATION)
		for len(data) > 0 {
			select {
			case <-ctx.Done():
				return errs.ErrStreamCancelled.Stream(s.streamID)
			default:
			}
			var chunk []byte

			maxWriteFrameSz, done := s.controller.UsePeerSetting(http2.SettingMaxFrameSize)
			endHeaders := len(data) <= int(maxWriteFrameSz)
			if !endHeaders {
				chunk, data = data[:maxWriteFrameSz], data[maxWriteFrameSz:]
			} else {
				chunk, data = data, nil
			}
			var err error
			if first {
				err = s.controller.WriteHeaders(http2.HeadersFrameParam{
					StreamID:      s.streamID,
					BlockFragment: chunk,
					EndStream:     last,
					EndHeaders:    endHeaders,
				})
				first = false
			} else {
				err = s.controller.WriteContinuation(s.streamID, endHeaders, chunk)
			}
			done()
			if err != nil {
				return errs.ErrFramerWrite.Stream(s.streamID).Wrap(err)
			}
		}
		return nil
	})
}

// TODO: maybe change this api
func (s *Stream) ReadHeaders(ctx context.Context) (*http2.MetaHeadersFrame, error) {
	select {
	case headers := <-s.chanHeaders:
		return headers, nil
	case <-s.done:
		// a header block that was delivered before the stream ended wins over
		// the close signal
		select {
		case headers := <-s.chanHeaders:
			return headers, nil
		default:
		}
		if s.doneReason == nil {
			return nil, errs.ErrStreamClosed.Stream(s.streamID)
		}
		return nil, s.doneReason
	case <-ctx.Done():
		return nil, errs.ErrStreamCancelled.Stream(s.streamID).Wrap(s.Reset(http2.ErrCodeCancel, false))
	}
}

var bodyWriteBuf = (&bufPool{}).init(
	[]int{
		1024,
		1024 * 16, // default max frame size
		1024 * 512},
	[]int{
		1024 * 8,
		1024 * 24,
		math.MaxInt},
)

func (s *Stream) takeOutflow(ctx context.Context, sz uint32) (uint32, error) {
	s.condOutflow.L.Lock()
	defer s.condOutflow.L.Unlock()
	for !s.outflow.Available() || !s.Conn.outflow.Available() {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		s.condOutflow.Wait()
	}
	take1 := s.outflow.Pay(sz)
	take2 := s.Conn.outflow.Pay(take1)
	if take2 < take1 {
		// returning less than had, will not overflow
		s.outflow.Refund(take1 - take2)
	}
	return take2, nil
}

func (s *Stream) WriteRequestBody(ctx context.Context, data io.Reader, sz int64, last bool) error {
	read := int64(0)
	maxWriteFrameSz, doneMWFS := s.controller.UsePeerSetting(http2.SettingMaxFrameSize)
	defer doneMWFS()
	bufSz := int(maxWriteFrameSz)
	if sz != -1 {
		bufSz = min(int(bufSz), int(sz))
	}
	buffer, bufIdx := bodyWriteBuf.get(bufSz)
	defer bodyWriteBuf.put(bufIdx, buffer)
	chunk := (*buffer)[:bufSz]
	current := uint32(0)
	readThreshold := uint32(min(bufSz-1024, 512))
	sawEOF := false
	var lastRdErr error
	for {
		select {
		case <-ctx.Done():
			return errs.ErrStreamCancelled.Stream(s.streamID)
		default:
		}
		if !sawEOF && current < readThreshold {
			var l int
			l, lastRdErr = data.Read(chunk[current:])
			sawEOF = lastRdErr == io.EOF
			current += uint32(l)
			read += int64(l)
		}
		if sawEOF && current == 0 && !last {
			// the body is fully written; END_STREAM comes with the trailers
			return nil
		}
		w, err := s.takeOutflow(ctx, current)
		if err != nil {
			return errs.ErrStreamCancelled.Stream(s.streamID).Wrap(err)
		}
		if !s.Valid() {
			return errs.ErrStreamReset.Stream(s.streamID)
		}
		endStream := last && sawEOF && w == current
		if w > 0 || endStream {
			if err := s.controller.WriteData(s.streamID, endStream, chunk[:w]); err != nil {
				return errs.ErrFramerWrite.Stream(s.streamID).Wrap(err)
			}
			copy(chunk[:current-w], chunk[w:current])
			current -= w
		}
		if sz != -1 && read > sz {
			return errs.ErrReqBodyTooLong.Stream(s.streamID)
		}
		if endStream {
			if lastRdErr == io.EOF && sz != -1 && read < sz {
				lastRdErr = io.ErrUnexpectedEOF
			}
			if lastRdErr != io.EOF {
				return errs.ErrReqBodyRead.Stream(s.streamID).Wrap(lastRdErr)
			}
			return nil // EOF
		}
	}
}
