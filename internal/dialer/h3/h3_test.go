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
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/quic-go/qpack"
	"github.com/sukoshi-lab/go-http/internal/http"
	"golang.org/x/net/quic"
)

func testCert(t *testing.T) tls.Certificate {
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

func serve(t *testing.T, ep *quic.Endpoint) {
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
		go handleRequest(t, st)
	}
}

func handleRequest(t *testing.T, st *quic.Stream) {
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
	}
	io.Copy(io.Discard, st) // request body

	var buf bytes.Buffer
	enc := qpack.NewEncoder(&buf)
	enc.WriteField(qpack.HeaderField{Name: ":status", Value: "200"})
	enc.Close()
	writeFrame(st, frameHeaders, buf.Bytes())
	writeFrame(st, frameData, []byte("hello h3"))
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
	go serve(t, ep)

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
		Method: "POST",
		URL:    "https://example.com/hello",
		Body:   "request body",
	}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{}
	if err := client.Do(context.Background(), pr, resp); err != nil {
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
}
