package h3

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"testing"

	"github.com/sukoshi-lab/go-http/internal/http"
	"golang.org/x/net/quic"
)

func benchmarkH3(b *testing.B, path string) {
	cert := testCert(b)
	ep, err := quic.Listen("udp", "127.0.0.1:0", &quic.Config{TLSConfig: &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h3"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	defer ep.Close(context.Background())
	go serve(b, ep, make(chan string, 1))

	pool := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		b.Fatal(err)
	}
	pool.AddCert(leaf)
	client, err := Dial(context.Background(), ep.LocalAddr().String(), &tls.Config{
		RootCAs:    pool,
		NextProtos: []string{"h3"},
		ServerName: "127.0.0.1",
	})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	if err := client.Setup(context.Background()); err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pr, err := (&http.Request{Method: "GET", URL: "https://example.com" + path}).Prepare()
		if err != nil {
			b.Fatal(err)
		}
		resp := &http.Response{}
		sess, _ := client.Session(ctx, nil)
		if err := sess.(*Stream).Do(ctx, pr, resp); err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			b.Fatal(err)
		}
		resp.Body.Close()
	}
}

func BenchmarkClientH3(b *testing.B)          { benchmarkH3(b, "/hello") }
func BenchmarkClientH3LargeBody(b *testing.B) { benchmarkH3(b, "/large") }
