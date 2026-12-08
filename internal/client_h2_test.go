package internal_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sukoshi-lab/go-http/internal"
	"github.com/sukoshi-lab/go-http/internal/dialer"
	"github.com/sukoshi-lab/go-http/internal/http"
)

func h2ClientFor(t *testing.T, srv *httptest.Server) *internal.Client {
	t.Helper()
	client := &internal.Client{}
	client.UseCoreDialer(func(cd *dialer.CoreDialer) dialer.Dialer {
		cd.TLSConfig.RootCAs, _ = x509.SystemCertPool()
		cd.TLSConfig.RootCAs.AddCert(srv.Certificate())
		return cd
	})
	return client
}

func TestClientHTTP2(t *testing.T) {
	const want = "hello from h2"
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("server received %s, want HTTP/2", r.Proto)
		}
		w.WriteHeader(200)
		io.WriteString(w, want)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := &internal.Client{}
	client.UseCoreDialer(func(cd *dialer.CoreDialer) dialer.Dialer {
		cd.TLSConfig.RootCAs, _ = x509.SystemCertPool()
		cd.TLSConfig.RootCAs.AddCert(server.Certificate())
		return cd
	})

	resp, err := client.CtxDo(context.Background(), &http.Request{
		Method: "GET", URL: server.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.Proto != "HTTP/2.0" {
		t.Errorf("response protocol is %q, want HTTP/2.0", resp.Proto)
	}
	if resp.StatusCode != 200 {
		t.Errorf("status code is %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != want {
		t.Errorf("body is %q, want %q", body, want)
	}
}

// TestClientHTTP2LargeBody reads a body larger than the initial stream window
// (so the peer must wait for WINDOW_UPDATE) and checks that sequential
// requests reuse the pooled connection.
func TestClientHTTP2LargeBody(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 320*1024) // 5 MiB
	var conns int32
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.WriteHeader(200)
		w.Write(body)
	}))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state nethttp.ConnState) {
		if state == nethttp.StateNew {
			atomic.AddInt32(&conns, 1)
		}
	}
	server.StartTLS()
	defer server.Close()

	client := &internal.Client{}
	client.UseCoreDialer(func(cd *dialer.CoreDialer) dialer.Dialer {
		cd.TLSConfig.RootCAs, _ = x509.SystemCertPool()
		cd.TLSConfig.RootCAs.AddCert(server.Certificate())
		return cd
	})

	for i := 0; i < 2; i++ {
		resp, err := client.CtxDo(context.Background(), &http.Request{Method: "GET", URL: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if len(got) != len(body) {
			t.Fatalf("request %d: read %d bytes, want %d", i, len(got), len(body))
		}
	}
	if n := atomic.LoadInt32(&conns); n != 1 {
		t.Errorf("opened %d connections for 2 sequential requests, want 1", n)
	}
}

// TestClientHTTP2Informational checks that a 1xx response does not become the
// final response (RFC 9113 Section 8.1).
func TestClientHTTP2Informational(t *testing.T) {
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Link", "</style.css>; rel=preload")
		w.WriteHeader(103)
		w.WriteHeader(200)
		io.WriteString(w, "final")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	resp, err := h2ClientFor(t, server).CtxDo(context.Background(), &http.Request{
		Method: "GET", URL: server.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "final" {
		t.Errorf("body = %q", body)
	}
}

func TestClientHTTP2ResponseTrailer(t *testing.T) {
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		w.Header().Set("Trailer", "X-Trailer")
		w.WriteHeader(200)
		io.WriteString(w, "body")
		w.Header().Set("X-Trailer", "value")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	resp, err := h2ClientFor(t, server).CtxDo(context.Background(), &http.Request{Method: "GET", URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(body) != "body" {
		t.Fatalf("body %q err %v", body, err)
	}
	if got := resp.Trailer.Get("X-Trailer"); got != "value" {
		t.Errorf("trailer = %q, want value", got)
	}
}

func TestClientHTTP2RequestTrailer(t *testing.T) {
	got := make(chan string, 1)
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		io.ReadAll(r.Body)
		got <- r.Trailer.Get("X-Req-Trailer")
		w.WriteHeader(200)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	resp, err := h2ClientFor(t, server).CtxDo(context.Background(), &http.Request{
		Method:  "POST",
		URL:     server.URL,
		Body:    "request body",
		Trailer: http.Header{"X-Req-Trailer": {"v"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	select {
	case v := <-got:
		if v != "v" {
			t.Errorf("server saw trailer %q, want v", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not receive the request trailer")
	}
}

// TestClientHTTP2Multiplex holds concurrent requests open on the server at the
// same time and checks that they share one connection.
func TestClientHTTP2Multiplex(t *testing.T) {
	const n = 8
	var inflight sync.WaitGroup
	inflight.Add(n + 1) // the warm-up request passes the barrier alone
	var mu sync.Mutex
	addrs := map[string]bool{}
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		mu.Lock()
		addrs[r.RemoteAddr] = true
		mu.Unlock()
		if r.URL.Path == "/warm" {
			inflight.Done()
		} else {
			inflight.Done()
			inflight.Wait()
		}
		io.WriteString(w, "ok")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	client := h2ClientFor(t, server)

	do := func(path string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.CtxDo(ctx, &http.Request{Method: "GET", URL: server.URL + path})
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return err
	}
	if err := do("/warm"); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() { errs <- do("/") }()
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if len(addrs) != 1 {
		t.Errorf("requests used %d connections, want 1", len(addrs))
	}
}

// TestClientHTTP2MaxConcurrentStreams checks that a request beyond the peer's
// SETTINGS_MAX_CONCURRENT_STREAMS opens another connection instead of waiting
// for a stream on the busy one.
func TestClientHTTP2MaxConcurrentStreams(t *testing.T) {
	const n = 2
	var inflight sync.WaitGroup
	inflight.Add(n)
	var mu sync.Mutex
	addrs := map[string]bool{}
	server := httptest.NewUnstartedServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		mu.Lock()
		addrs[r.RemoteAddr] = true
		mu.Unlock()
		if r.URL.Path != "/warm" {
			inflight.Done()
			inflight.Wait()
		}
		io.WriteString(w, "ok")
	}))
	server.EnableHTTP2 = true
	server.Config.HTTP2 = &nethttp.HTTP2Config{MaxConcurrentStreams: 1}
	server.StartTLS()
	defer server.Close()
	client := h2ClientFor(t, server)

	do := func(path string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.CtxDo(ctx, &http.Request{Method: "GET", URL: server.URL + path})
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return err
	}
	if err := do("/warm"); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() { errs <- do("/") }()
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if len(addrs) != n {
		t.Errorf("requests used %d connections, want %d", len(addrs), n)
	}
}

type busyOnceDialer struct {
	dials int
}

type busyConn struct{}

func (busyConn) Do(context.Context, *http.PreparedRequest, *http.Response) error {
	return http.ErrConnBusy
}

type okConn struct{}

func (okConn) Do(_ context.Context, _ *http.PreparedRequest, resp *http.Response) error {
	resp.StatusCode = 200
	resp.Body = io.NopCloser(strings.NewReader("ok"))
	return nil
}

func (d *busyOnceDialer) Dial(context.Context, *http.PreparedRequest) (http.Conn, error) {
	d.dials++
	if d.dials == 1 {
		return busyConn{}, nil
	}
	return okConn{}, nil
}

func (d *busyOnceDialer) Unwrap() dialer.Dialer { return nil }

// TestClientRedialOnConnBusy checks that a request refused with ErrConnBusy
// is dialed again.
func TestClientRedialOnConnBusy(t *testing.T) {
	d := &busyOnceDialer{}
	client := &internal.Client{}
	client.UseDialer(func(dialer.Dialer) dialer.Dialer { return d })
	resp, err := client.CtxDo(context.Background(), &http.Request{Method: "GET", URL: "https://example.com/"})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if d.dials != 2 {
		t.Errorf("dialed %d times, want 2", d.dials)
	}
}
