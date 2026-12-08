package h2c

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	errs "github.com/sukoshi-lab/go-http/internal/dialer/h2c/errors"
	"github.com/sukoshi-lab/go-http/internal/http"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// startConn runs the client handshake against a frame-level peer on the other
// end of a pipe and returns the peer framer.
func startConn(t *testing.T) (*Conn, *http2.Framer, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type accepted struct {
		conn net.Conn
		err  error
	}
	ch := make(chan accepted, 1)
	go func() {
		conn, err := ln.Accept()
		ch <- accepted{conn, err}
	}()
	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	a := <-ch
	if a.err != nil {
		t.Fatal(a.err)
	}
	srv := a.conn
	t.Cleanup(func() {
		cli.Close()
		srv.Close()
	})
	c := NewConn(cli)
	done := make(chan error, 1)
	go func() { done <- c.Setup(context.Background()) }()

	fr := http2.NewFramer(srv, srv)
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(srv, preface); err != nil {
		t.Fatal(err)
	}
	if _, err := fr.ReadFrame(); err != nil { // client SETTINGS
		t.Fatal(err)
	}
	if err := fr.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handshake timed out")
	}
	return c, fr, srv
}

func expectGoAway(t *testing.T, fr *http2.Framer, srv net.Conn, code http2.ErrCode) {
	t.Helper()
	srv.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if g, ok := f.(*http2.GoAwayFrame); ok {
			if g.ErrCode != code {
				t.Fatalf("GOAWAY code = %v, want %v", g.ErrCode, code)
			}
			return
		}
	}
}

func TestWindowUpdateZeroIncrement(t *testing.T) {
	_, fr, srv := startConn(t)
	// The x/net Framer refuses to write a zero increment, so send it raw:
	// length=4, type=WINDOW_UPDATE(0x8), flags=0, stream=0, increment=0.
	if _, err := srv.Write([]byte{0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	expectGoAway(t, fr, srv, http2.ErrCodeProtocol)
}

func TestWindowUpdateIdleStream(t *testing.T) {
	_, fr, srv := startConn(t)
	if err := fr.WriteWindowUpdate(1, 1); err != nil { // stream 1 was never opened
		t.Fatal(err)
	}
	expectGoAway(t, fr, srv, http2.ErrCodeProtocol)
}

func TestPingAck(t *testing.T) {
	_, fr, srv := startConn(t)
	var data [8]byte
	if err := fr.WritePing(false, data); err != nil {
		t.Fatal(err)
	}
	// a valid PING must be answered with an ACK, not a GOAWAY
	srv.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if p, ok := f.(*http2.PingFrame); ok {
			if !p.IsAck() {
				t.Fatal("expected a PING ACK")
			}
			return
		}
		if g, ok := f.(*http2.GoAwayFrame); ok {
			t.Fatalf("unexpected GOAWAY %v", g.ErrCode)
		}
	}
}

func TestContentLengthMismatch(t *testing.T) {
	c, fr, srv := startConn(t)
	pr, err := (&http.Request{Method: "GET", URL: "https://example.com/"}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{}
	done := make(chan error, 1)
	sess, _ := c.Session(context.Background(), nil)
	go func() { done <- sess.(*Stream).Do(context.Background(), pr, resp) }()

	srv.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := f.(*http2.HeadersFrame); ok {
			break
		}
	}

	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)
	enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
	enc.WriteField(hpack.HeaderField{Name: "content-length", Value: "5"})
	if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: buf.Bytes(), EndHeaders: true}); err != nil {
		t.Fatal(err)
	}
	if err := fr.WriteData(1, true, []byte("abc")); err != nil {
		t.Fatal(err)
	}

	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !errors.Is(err, errs.ErrContentLength) {
		t.Fatalf("read error = %v, want ErrContentLength", err)
	}
}

func readRequestHeaders(t *testing.T, fr *http2.Framer, srv net.Conn) {
	t.Helper()
	srv.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := f.(*http2.HeadersFrame); ok {
			return
		}
	}
}

func TestMalformedResponse(t *testing.T) {
	cases := []struct {
		name   string
		fields []hpack.HeaderField
	}{
		{"missing status", []hpack.HeaderField{{Name: "x-a", Value: "b"}}},
		{"duplicate status", []hpack.HeaderField{{Name: ":status", Value: "200"}, {Name: ":status", Value: "200"}}},
		{"pseudo after regular", []hpack.HeaderField{{Name: "x-a", Value: "b"}, {Name: ":status", Value: "200"}}},
		{"uppercase name", []hpack.HeaderField{{Name: ":status", Value: "200"}, {Name: "X-A", Value: "b"}}},
		{"connection field", []hpack.HeaderField{{Name: ":status", Value: "200"}, {Name: "connection", Value: "close"}}},
		{"invalid value", []hpack.HeaderField{{Name: ":status", Value: "200"}, {Name: "x-a", Value: "a\rb"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, fr, srv := startConn(t)
			pr, err := (&http.Request{Method: "GET", URL: "https://example.com/"}).Prepare()
			if err != nil {
				t.Fatal(err)
			}
			resp := &http.Response{}
			done := make(chan error, 1)
			sess, _ := c.Session(context.Background(), nil)
			go func() { done <- sess.(*Stream).Do(context.Background(), pr, resp) }()
			readRequestHeaders(t, fr, srv)

			var buf bytes.Buffer
			enc := hpack.NewEncoder(&buf)
			for _, f := range tc.fields {
				enc.WriteField(f)
			}
			if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: buf.Bytes(), EndHeaders: true, EndStream: true}); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("malformed response was accepted")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timeout")
			}
		})
	}
}

func TestDataBeforeHeaders(t *testing.T) {
	c, fr, srv := startConn(t)
	pr, err := (&http.Request{Method: "GET", URL: "https://example.com/"}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{}
	done := make(chan error, 1)
	sess, _ := c.Session(context.Background(), nil)
	go func() { done <- sess.(*Stream).Do(context.Background(), pr, resp) }()
	readRequestHeaders(t, fr, srv)

	if err := fr.WriteData(1, false, []byte("x")); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)
	enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
	if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: 1, BlockFragment: buf.Bytes(), EndHeaders: true, EndStream: true}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("DATA before HEADERS was accepted")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
}

// TestMaxConcurrentStreamsLowered checks that a stream handed out before the
// peer lowers SETTINGS_MAX_CONCURRENT_STREAMS is refused with ErrConnBusy
// instead of opening a stream beyond the new limit.
func TestMaxConcurrentStreamsLowered(t *testing.T) {
	c, fr, srv := startConn(t)
	// both sessions are handed out before the peer lowers the limit to 1
	var sess [2]*Stream
	for i := range sess {
		s, err := c.Session(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		sess[i] = s.(*Stream)
	}
	if err := fr.WriteSettings(http2.Setting{ID: http2.SettingMaxConcurrentStreams, Val: 1}); err != nil {
		t.Fatal(err)
	}
	srv.SetReadDeadline(time.Now().Add(5 * time.Second))
	for acks := 0; acks < 2; { // the handshake SETTINGS and this one
		f, err := fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if sf, ok := f.(*http2.SettingsFrame); ok && sf.IsAck() {
			acks++
		}
	}

	pr, err := (&http.Request{Method: "GET", URL: "https://example.com/"}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go sess[0].Do(ctx, pr, &http.Response{})
	readRequestHeaders(t, fr, srv) // stream 1 stays open

	if err := sess[1].Do(ctx, pr, &http.Response{}); !errors.Is(err, http.ErrConnBusy) || !errors.Is(err, ErrConnBusy) {
		t.Fatalf("Do beyond the lowered limit returned %v, want http.ErrConnBusy and h2c.ErrConnBusy", err)
	}
	srv.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	for {
		f, err := fr.ReadFrame()
		if err != nil {
			return // no frame for the refused request
		}
		if _, ok := f.(*http2.HeadersFrame); ok {
			t.Fatalf("refused request sent HEADERS on stream %d", f.Header().StreamID)
		}
	}
}
