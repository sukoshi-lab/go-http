package h2c

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"golang.org/x/net/http2"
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
