package h2c

import (
	"context"
	"errors"
	"strings"

	errs "github.com/sukoshi-lab/go-http/internal/dialer/h2c/errors"
	"github.com/sukoshi-lab/go-http/internal/dialer/hdr"
	"github.com/sukoshi-lab/go-http/internal/http"

	"golang.org/x/net/http2"
)

// do marshals the request as one stream and unmarshals the response headers
// from it. The response body streams from the stream's data pipe until the
// server ends the stream.
func (s *Stream) do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	if err := s.writeRequest(ctx, req); err != nil {
		if s.ID() == 0 {
			s.CloseWithError(err)
		} else {
			switch {
			case errors.Is(err, errs.ErrStreamCancelled):
				s.Reset(http2.ErrCodeCancel, false)
			case errors.Is(err, errs.ErrFramerWrite):
				s.Reset(http2.ErrCodeProtocol, false)
			default:
				s.Reset(http2.ErrCodeInternal, false)
			}
		}
		return err
	}
	return s.readResponse(ctx, resp)
}

// writeRequest writes the request as one stream: header fields first, then
// the body as flow-controlled DATA frames.
func (s *Stream) writeRequest(ctx context.Context, req *http.PreparedRequest) error {
	// the body is taken only after the stream gets an ID, so a request
	// refused with ErrConnBusy can take it again on another connection
	streamID, writtenHeaders, err := s.Conn.AssignStreamID(s)
	if err != nil {
		return err
	}
	body, err := req.GetBody()
	if err != nil {
		writtenHeaders()
		return err
	}
	defer body.Close() // request body is ALWAYS closed
	hasBody := body != http.NoBody

	// wake flow-control waits when ctx is done
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			s.condOutflow.L.Lock()
			s.condOutflow.Broadcast()
			s.condOutflow.L.Unlock()
		case <-stop:
		}
	}()

	hasTrailer := len(req.Trailer) > 0

	errCh := make(chan error, 1)
	go func() {
		err := s.WriteHeaders(ctx, func(f func(k, v string)) {
			hdr.WriteRequestFields(req, hasBody, f)
		}, !hasBody && !hasTrailer)
		writtenHeaders() // the next request may start writing its headers
		if err == nil && hasBody {
			err = s.WriteRequestBody(ctx, body, req.ContentLength, !hasTrailer)
		}
		if err == nil && hasTrailer {
			err = s.WriteHeaders(ctx, func(f func(k, v string)) {
				for k, v := range req.Trailer {
					for _, v := range v {
						f(strings.ToLower(k), v)
					}
				}
			}, true)
		}
		errCh <- err
	}()

	select {
	case err = <-errCh:
	case <-ctx.Done():
		err = errs.ErrStreamCancelled.Stream(streamID)
	}
	if err == nil {
		s.localClose()
	}
	return err
}

// readResponse reads the response header block and maps it into resp. The
// body streams from resp.Body until the server ends the stream.
func (s *Stream) readResponse(ctx context.Context, resp *http.Response) error {
	for {
		frame, err := s.ReadHeaders(ctx)
		if err != nil {
			return err
		}
		resp.Header = make(http.Header)
		resp.ContentLength = -1
		var dec hdr.ResponseHeader
		for _, hf := range frame.Fields {
			if err := dec.Field(hf.Name, hf.Value, resp); err != nil {
				s.Reset(http2.ErrCodeProtocol, false)
				return err
			}
		}
		if err := dec.Done(); err != nil {
			s.Reset(http2.ErrCodeProtocol, false)
			return err
		}
		// RFC 9113 Section 8.1: informational responses precede the final one.
		if resp.StatusCode/100 == 1 {
			continue
		}
		resp.Proto = "HTTP/2.0"
		resp.Body = s
		return nil
	}
}
