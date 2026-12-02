package http1_test

import (
	"context"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/sukoshi-lab/go-http/internal"
	"github.com/sukoshi-lab/go-http/internal/dialer"
	"github.com/sukoshi-lab/go-http/internal/dialer/http1"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
)

type tCase struct {
	data []byte
	req  *http.Request
}

var reqShouldBe = map[string]tCase{
	"BasicRequest": {
		req: &http.Request{
			Method: "GET",
			URL:    "http://www.example.com",
		},
		data: []byte("GET / HTTP/1.1\r\nHost: www.example.com\r\n\r\n"),
	},
	"RequestWithPort": {
		req: &http.Request{
			Method: "GET",
			URL:    "http://www.example.com:1123",
		},
		data: []byte("GET / HTTP/1.1\r\nHost: www.example.com:1123\r\n\r\n"),
	},
	"QueryNonStandard": {
		req: &http.Request{
			Method: "GET",
			URL:    "http://www.example.com/test?1=33=1",
		},
		data: []byte("GET /test?1=33=1 HTTP/1.1\r\nHost: www.example.com\r\n\r\n"),
	},
	"HeaderNotCanonicalized": {
		req: &http.Request{
			Method: "GET",
			URL:    "http://www.example.com/",
			Header: http.Header{"x-123-vv": {"1"}},
		},
		data: []byte("GET / HTTP/1.1\r\nHost: www.example.com\r\nx-123-vv: 1\r\n\r\n"),
	},
	"URIFragmentNotIncluded": {
		req: &http.Request{
			Method: "GET",
			URL:    "http://www.example.com/?test=1#frag",
		},
		data: []byte("GET /?test=1 HTTP/1.1\r\nHost: www.example.com\r\n\r\n"),
	},
}

func TestRequestSerialize(t *testing.T) {
	for name, cas := range reqShouldBe {
		tCase := cas
		t.Run(name, func(t *testing.T) {
			req := SendSingleRequest(t, tCase.req)
			if err := iotest.TestReader(req, tCase.data); err != nil {
				t.Error(err)
			}
		})
	}
}

type inner struct {
	net.Conn
}
type CombinedReadWriteCloser struct {
	inner
	io.Reader
	io.Writer
	io.Closer
}

type TestDialer struct {
	net.Conn
}

// Dial implements internal.Dialer.
func (t *TestDialer) Dial(ctx context.Context, r *http.PreparedRequest) (http.Conn, error) {
	conn := &http1.Conn{Conn: t.Conn}
	if err := conn.Setup(ctx); err != nil {
		return nil, err
	}
	if _, err := conn.Session(ctx, nil); err != nil {
		return nil, err
	}
	return conn, nil
}

// Unwrap implements internal.Dialer.
func (t *TestDialer) Unwrap() dialer.Dialer {
	return nil
}

func SendSingleRequest(t *testing.T, req *http.Request) io.Reader {
	readResponse, writeResponse := io.Pipe()
	go io.Copy(writeResponse, strings.NewReader("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))

	readRequest, writeRequest := io.Pipe()
	c := &internal.Client{}
	c.UseDialer(func(dialer.Dialer) dialer.Dialer {
		return &TestDialer{CombinedReadWriteCloser{
			Reader: readResponse,
			Writer: writeRequest,
			Closer: writeRequest,
		}}
	})
	go func() {
		resp, err := c.CtxDo(context.Background(), req)
		if err != nil {
			t.Error(err)
		}
		resp.Body.Close()
	}()
	return readRequest
}

// TestCancelAfterBodyClose cancels each request right after closing its body,
// while the next request waits for the single pooled connection. The
// cancellation must not close the connection the next request now holds.
func TestCancelAfterBodyClose(t *testing.T) {
	const n = 8
	srv := httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		time.Sleep(10 * time.Millisecond) // queue the other requests on the pool
		io.WriteString(w, "ok")
	}))
	defer srv.Close()
	dial := func(ctx context.Context) (netpool.Conn, error) {
		c, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return &http1.Conn{Conn: c}, nil
	}
	pool := netpool.NewPool(n, 1, 0)
	do := func() error {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sess, err := pool.Connect(ctx, dial)
		if err != nil {
			return err
		}
		pr, err := (&http.Request{Method: "GET", URL: srv.URL}).Prepare()
		if err != nil {
			return err
		}
		resp := &http.Response{}
		if err := sess.(*http1.Conn).Do(ctx, pr, resp); err != nil {
			return err
		}
		defer resp.Body.Close()
		_, err = io.ReadAll(resp.Body)
		return err
	}
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() { errs <- do() }()
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}
