package h3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"

	"github.com/quic-go/qpack"
	"github.com/sukoshi-lab/go-http/internal/dialer/hdr"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
	"golang.org/x/net/quic"
)

type streamState uint32

const (
	streamStateIdle streamState = iota
	streamStateOpen
	streamStateClosed
)

const maxFieldSectionSize = 1 << 20

// Stream is one request/response exchange on a QUIC bidirectional stream.
type Stream struct {
	*Conn
	st        *quic.Stream
	slot      netpool.Session
	state     uint32
	resp      *http.Response
	reqMethod string
	body      *bodyReader
}

var ErrContentLength = errors.New("h3: content-length does not match the received data")

// h3MessageError is RFC 9114 Section 8.1 H3_MESSAGE_ERROR.
const h3MessageError = 0x10e

func (s *Stream) do(ctx context.Context, req *http.PreparedRequest, resp *http.Response) error {
	atomic.StoreUint32(&s.state, uint32(streamStateOpen))
	s.st.SetReadContext(ctx)
	s.st.SetWriteContext(ctx)

	body, err := req.GetBody()
	if err != nil {
		return err
	}
	defer body.Close() // request body is ALWAYS closed
	hasBody := body != http.NoBody

	var block bytes.Buffer
	enc := qpack.NewEncoder(&block)
	var encErr error
	hdr.WriteRequestFields(req, hasBody, func(k, v string) {
		if err := enc.WriteField(qpack.HeaderField{Name: k, Value: v}); err != nil && encErr == nil {
			encErr = err
		}
	})
	if encErr != nil {
		return encErr
	}
	if err := enc.Close(); err != nil {
		return err
	}
	if err := writeFrame(s.st, frameHeaders, block.Bytes()); err != nil {
		return err
	}
	if hasBody {
		buf := make([]byte, 16*1024)
		for {
			n, rerr := body.Read(buf)
			if n > 0 {
				if err := writeFrame(s.st, frameData, buf[:n]); err != nil {
					return err
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				return rerr
			}
		}
	}
	if len(req.Trailer) > 0 {
		var trailer bytes.Buffer
		tenc := qpack.NewEncoder(&trailer)
		for k, v := range req.Trailer {
			for _, v := range v {
				if err := tenc.WriteField(qpack.HeaderField{Name: strings.ToLower(k), Value: v}); err != nil {
					return err
				}
			}
		}
		if err := tenc.Close(); err != nil {
			return err
		}
		if err := writeFrame(s.st, frameHeaders, trailer.Bytes()); err != nil {
			return err
		}
	}
	if err := s.st.Flush(); err != nil {
		return err
	}
	s.st.CloseWrite()

	for {
		typ, length, err := readFrameHeader(s.st)
		if err != nil {
			return err
		}
		if typ == frameData {
			s.st.Reset(h3MessageError)
			return errors.New("h3: DATA before response headers")
		}
		if typ != frameHeaders {
			if err := discard(s.st, length); err != nil {
				return err
			}
			continue
		}
		if length > maxFieldSectionSize {
			return errors.New("h3: header section too large")
		}
		block := make([]byte, length)
		if _, err := io.ReadFull(s.st, block); err != nil {
			return err
		}
		resp.Header = make(http.Header)
		resp.ContentLength = -1
		var dec hdr.ResponseHeader
		next := qpack.NewDecoder().Decode(block)
		for {
			hf, err := next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			if err := dec.Field(hf.Name, hf.Value, resp); err != nil {
				s.st.Reset(h3MessageError)
				return err
			}
		}
		if err := dec.Done(); err != nil {
			s.st.Reset(h3MessageError)
			return err
		}
		// RFC 9114 Section 4.1: informational responses precede the final one.
		if resp.StatusCode/100 == 1 {
			continue
		}
		resp.Proto = "HTTP/3.0"
		s.body = &bodyReader{s: s}
		resp.Body = s.body
		return nil
	}
}

// finish ends the exchange and returns the pool slot.
func (s *Stream) finish() {
	if atomic.SwapUint32(&s.state, uint32(streamStateClosed)) == uint32(streamStateClosed) {
		return
	}
	if s.slot != nil {
		slot := s.slot
		s.slot = nil
		slot.Release(false)
	}
}

type bodyReader struct {
	s       *Stream
	remain  uint64
	readLen int64
	done    bool
}

func (b *bodyReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.done {
		return 0, io.EOF
	}
	for {
		if b.remain > 0 {
			if uint64(len(p)) > b.remain {
				p = p[:int(b.remain)]
			}
			n, err := b.s.st.Read(p)
			b.remain -= uint64(n)
			b.readLen += int64(n)
			if err != nil {
				if err == io.EOF {
					b.finish()
					return n, io.EOF
				}
				b.finish()
				return n, err
			}
			return n, nil
		}
		typ, length, err := readFrameHeader(b.s.st)
		if err != nil {
			b.finish()
			if err == io.EOF {
				if !b.contentLengthOK() {
					return 0, ErrContentLength
				}
				return 0, io.EOF
			}
			return 0, err
		}
		if typ == frameHeaders {
			// trailing header block
			if length > maxFieldSectionSize {
				b.finish()
				return 0, errors.New("h3: trailer section too large")
			}
			block := make([]byte, length)
			if _, err := io.ReadFull(b.s.st, block); err != nil {
				b.finish()
				return 0, err
			}
			if b.s.resp.Trailer == nil {
				b.s.resp.Trailer = make(http.Header)
			}
			next := qpack.NewDecoder().Decode(block)
			for {
				hf, err := next()
				if err == io.EOF {
					break
				}
				if err != nil {
					b.finish()
					return 0, err
				}
				if len(hf.Name) > 0 && hf.Name[0] == ':' {
					b.finish()
					return 0, errors.New("h3: pseudo-header in trailers")
				}
				if err := hdr.ValidField(hf.Name, hf.Value); err != nil {
					b.finish()
					return 0, err
				}
				b.s.resp.Trailer.Add(hf.Name, hf.Value)
			}
			continue
		}
		if typ != frameData {
			if err := discard(b.s.st, length); err != nil {
				b.finish()
				return 0, err
			}
			continue
		}
		b.remain = length
	}
}

func (b *bodyReader) Close() error {
	if b.done {
		return nil
	}
	b.s.st.Reset(0x10c) // H3_REQUEST_CANCELLED
	b.finish()
	return nil
}

// contentLengthOK checks the received body against the content-length header
// (RFC 9114 Section 4.1.2). Messages defined to have no content are exempt.
func (b *bodyReader) contentLengthOK() bool {
	resp := b.s.resp
	if resp == nil || resp.ContentLength < 0 {
		return true
	}
	switch {
	case b.s.reqMethod == "HEAD":
		return true
	case resp.StatusCode/100 == 1, resp.StatusCode == 204, resp.StatusCode == 304:
		return true
	case b.s.reqMethod == "CONNECT" && resp.StatusCode/100 == 2:
		return true
	}
	return b.readLen == resp.ContentLength
}

func (b *bodyReader) finish() {
	if b.done {
		return
	}
	b.done = true
	b.s.finish()
}
