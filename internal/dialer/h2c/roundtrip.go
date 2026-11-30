package h2c

import (
	"context"
	"errors"
	nhttp "net/http"
	"strconv"

	errs "github.com/sukoshi-lab/go-http/internal/dialer/h2c/errors"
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
	body, err := req.GetBody()
	if err != nil {
		return err
	}
	defer body.Close() // request body is ALWAYS closed
	hasBody := body != http.NoBody

	// wake stream-capacity and flow-control waits when ctx is done
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			s.condOutflow.L.Lock()
			s.condOutflow.Broadcast()
			s.condOutflow.L.Unlock()
			s.Conn.muActive.Lock()
			s.Conn.condActive.Broadcast()
			s.Conn.muActive.Unlock()
		case <-stop:
		}
	}()

	streamID, writtenHeaders, err := s.Conn.AssignStreamID(ctx, s)
	if err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() {
		err := s.WriteHeaders(ctx, func(f func(k, v string)) {
			f(":method", req.Method)
			f(":authority", req.HeaderHost)
			if req.Method != "CONNECT" {
				f(":scheme", req.U.Scheme)
				f(":path", req.U.RequestURI())
			}
			for k, v := range req.Header {
				for _, v := range v {
					f(k, v)
				}
			}
			if hasBody && req.ContentLength != -1 {
				f("content-length", strconv.FormatInt(req.ContentLength, 10))
			}
		}, !hasBody /* && request has no trailers */)
		writtenHeaders() // the next request may start writing its headers
		if err == nil && hasBody {
			err = s.WriteRequestBody(ctx, body, req.ContentLength, true)
		}
		// TODO: trailers support
		errCh <- err
	}()

	select {
	case err = <-errCh:
	case <-ctx.Done():
		err = errs.ErrStreamCancelled.Stream(streamID)
	}
	return err
}

// readResponse reads the response header block and maps it into resp. The
// body streams from resp.Body until the server ends the stream.
func (s *Stream) readResponse(ctx context.Context, resp *http.Response) error {
	frame, err := s.ReadHeaders(ctx)
	if err != nil {
		return err
	}
	resp.Header = make(http.Header)
	for _, hf := range frame.Fields {
		if len(hf.Name) > 0 && hf.Name[0] == ':' {
			if hf.Name != ":status" {
				return errors.New("invalid response header")
			}
			code, err := strconv.Atoi(hf.Value)
			if err != nil {
				return err
			}
			resp.StatusCode = code
			resp.Status = hf.Value + " " + nhttp.StatusText(code)
			continue
		}
		resp.Header.Add(hf.Name, hf.Value)
	}
	resp.Proto = "HTTP/2.0"
	resp.Body = s
	return nil
}
