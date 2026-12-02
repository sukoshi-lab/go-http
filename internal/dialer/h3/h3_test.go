package h3

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/qpack"
	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
	"golang.org/x/net/quic"
)

func testCert(t testing.TB) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func serve(t testing.TB, ep *quic.Endpoint, reqTrailer chan<- string) {
	conn, err := ep.Accept(context.Background())
	if err != nil {
		return
	}
	for {
		st, err := conn.AcceptStream(context.Background())
		if err != nil {
			return
		}
		if st.IsReadOnly() {
			go io.Copy(io.Discard, st)
			continue
		}
		go handleRequest(t, st, reqTrailer)
	}
}

func handleRequest(t testing.TB, st *quic.Stream, reqTrailer chan<- string) {
	typ, length, err := readFrameHeader(st)
	if err != nil || typ != frameHeaders {
		t.Errorf("server: first frame type=%d err=%v", typ, err)
		return
	}
	block := make([]byte, length)
	if _, err := io.ReadFull(st, block); err != nil {
		t.Errorf("server: read header block: %v", err)
		return
	}
	var fields []qpack.HeaderField
	var path string
	next := qpack.NewDecoder().Decode(block)
	for {
		hf, err := next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Errorf("server: decode: %v", err)
			return
		}
		fields = append(fields, hf)
		if hf.Name == ":path" {
			path = hf.Value
		}
	}
	// the rest of the request: DATA frames, then optional trailers
	for {
		typ, length, err := readFrameHeader(st)
		if err != nil {
			break // FIN
		}
		block := make([]byte, length)
		if _, err := io.ReadFull(st, block); err != nil {
			break
		}
		if typ != frameHeaders {
			continue
		}
		next := qpack.NewDecoder().Decode(block)
		for {
			hf, err := next()
			if err == io.EOF {
				break
			}
			if err != nil {
				break
			}
			if hf.Name == "x-req-trailer" {
				reqTrailer <- hf.Value
			}
		}
	}

	var buf bytes.Buffer
	enc := qpack.NewEncoder(&buf)
	enc.WriteField(qpack.HeaderField{Name: ":status", Value: "200"})
	if path == "/mismatch" {
		enc.WriteField(qpack.HeaderField{Name: "content-length", Value: "100"})
	}
	enc.Close()
	writeFrame(st, frameHeaders, buf.Bytes())
	body := []byte("hello h3")
	if path == "/large" {
		body = bytes.Repeat([]byte("x"), 1<<20)
	}
	writeFrame(st, frameData, body)

	var tb bytes.Buffer
	tenc := qpack.NewEncoder(&tb)
	tenc.WriteField(qpack.HeaderField{Name: "x-trailer", Value: "resp"})
	tenc.Close()
	writeFrame(st, frameHeaders, tb.Bytes())
	st.Flush()
	st.CloseWrite()
	st.Close()
}

func TestClient(t *testing.T) {
	cert := testCert(t)
	srvTLS := &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"h3"}}
	ep, err := quic.Listen("udp", "127.0.0.1:0", &quic.Config{TLSConfig: srvTLS})
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close(context.Background())
	reqTrailer := make(chan string, 1)
	go serve(t, ep, reqTrailer)

	pool := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	pool.AddCert(leaf)
	client, err := Dial(context.Background(), ep.LocalAddr().String(), &tls.Config{
		RootCAs:    pool,
		NextProtos: []string{"h3"},
		ServerName: "127.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Setup(context.Background()); err != nil {
		t.Fatal(err)
	}

	pr, err := (&http.Request{
		Method:  "POST",
		URL:     "https://example.com/hello",
		Body:    "request body",
		Trailer: http.Header{"X-Req-Trailer": {"req"}},
	}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{}
	sess, _ := client.Session(context.Background(), nil)
	if err := sess.(*Stream).Do(context.Background(), pr, resp); err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.Proto != "HTTP/3.0" {
		t.Errorf("proto = %q", resp.Proto)
	}
	if resp.StatusCode != 200 {
		t.Errorf("status = %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "hello h3" {
		t.Errorf("body = %q", body)
	}
	if got := resp.Trailer.Get("X-Trailer"); got != "resp" {
		t.Errorf("response trailer = %q", got)
	}
	select {
	case got := <-reqTrailer:
		if got != "req" {
			t.Errorf("request trailer = %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Error("server did not receive the request trailer")
	}
}

func TestContentLengthMismatch(t *testing.T) {
	cert := testCert(t)
	srvTLS := &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"h3"}}
	ep, err := quic.Listen("udp", "127.0.0.1:0", &quic.Config{TLSConfig: srvTLS})
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close(context.Background())
	reqTrailer := make(chan string, 1)
	go serve(t, ep, reqTrailer)

	pool := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	pool.AddCert(leaf)
	client, err := Dial(context.Background(), ep.LocalAddr().String(), &tls.Config{
		RootCAs:    pool,
		NextProtos: []string{"h3"},
		ServerName: "127.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Setup(context.Background()); err != nil {
		t.Fatal(err)
	}

	pr, err := (&http.Request{Method: "GET", URL: "https://example.com/mismatch"}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{}
	sess, _ := client.Session(context.Background(), nil)
	if err := sess.(*Stream).Do(context.Background(), pr, resp); err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !errors.Is(err, ErrContentLength) {
		t.Fatalf("read error = %v, want ErrContentLength", err)
	}
}

// TestPoolMultiplex keeps concurrent exchanges open through the pool. The
// server accepts a single connection, so a second dialed connection would
// never be served.
func TestPoolMultiplex(t *testing.T) {
	const n = 8
	cert := testCert(t)
	srvTLS := &tls.Config{Certificates: []tls.Certificate{cert}, NextProtos: []string{"h3"}}
	ep, err := quic.Listen("udp", "127.0.0.1:0", &quic.Config{TLSConfig: srvTLS})
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close(context.Background())
	go serve(t, ep, make(chan string, 1))

	roots := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots.AddCert(leaf)
	cliTLS := &tls.Config{RootCAs: roots, NextProtos: []string{"h3"}, ServerName: "127.0.0.1"}
	pool := netpool.NewPool(n, n, 0)
	dial := func(ctx context.Context) (netpool.Conn, error) {
		return Dial(ctx, ep.LocalAddr().String(), cliTLS)
	}

	var headers sync.WaitGroup
	headers.Add(n)
	do := func(hold bool) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sess, err := pool.Connect(ctx, dial)
		if err != nil {
			return err
		}
		pr, err := (&http.Request{Method: "GET", URL: "https://example.com/hello"}).Prepare()
		if err != nil {
			return err
		}
		resp := &http.Response{}
		if err := sess.(*Stream).Do(ctx, pr, resp); err != nil {
			return err
		}
		defer resp.Body.Close()
		if hold {
			headers.Done()
			headers.Wait()
		}
		_, err = io.ReadAll(resp.Body)
		return err
	}
	if err := do(false); err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() { errs <- do(true) }()
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
