package internal_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	nethttp "net/http"
	"net/http/httptest"
	"testing"

	"github.com/sukoshi-lab/go-http/internal"
	"github.com/sukoshi-lab/go-http/internal/dialer"
	"github.com/sukoshi-lab/go-http/internal/http"
)

var benchBody = bytes.Repeat([]byte("x"), 1<<20)

func benchHandler(w nethttp.ResponseWriter, r *nethttp.Request) {
	if r.URL.Path == "/large" {
		w.Header().Set("Content-Length", "1048576")
		w.Write(benchBody)
		return
	}
	io.WriteString(w, "hello")
}

func benchClient(b *testing.B, client *internal.Client, url string) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.CtxDo(context.Background(), &http.Request{Method: "GET", URL: url})
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			b.Fatal(err)
		}
		resp.Body.Close()
	}
}

func BenchmarkH1(b *testing.B) {
	srv := httptest.NewServer(nethttp.HandlerFunc(benchHandler))
	defer srv.Close()
	benchClient(b, &internal.Client{}, srv.URL)
}

func BenchmarkH1LargeBody(b *testing.B) {
	srv := httptest.NewServer(nethttp.HandlerFunc(benchHandler))
	defer srv.Close()
	benchClient(b, &internal.Client{}, srv.URL+"/large")
}

func benchH2(b *testing.B, path string) {
	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(benchHandler))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	client := &internal.Client{}
	client.UseCoreDialer(func(cd *dialer.CoreDialer) dialer.Dialer {
		cd.TLSConfig.RootCAs, _ = x509.SystemCertPool()
		cd.TLSConfig.RootCAs.AddCert(srv.Certificate())
		return cd
	})
	benchClient(b, client, srv.URL+path)
}

func BenchmarkH2(b *testing.B)          { benchH2(b, "") }
func BenchmarkH2LargeBody(b *testing.B) { benchH2(b, "/large") }

func benchStdlib(b *testing.B, client *nethttp.Client, url string) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Get(url)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			b.Fatal(err)
		}
		resp.Body.Close()
	}
}

func BenchmarkStdlibH1(b *testing.B) {
	srv := httptest.NewServer(nethttp.HandlerFunc(benchHandler))
	defer srv.Close()
	benchStdlib(b, srv.Client(), srv.URL)
}

func BenchmarkStdlibH2(b *testing.B) {
	srv := httptest.NewUnstartedServer(nethttp.HandlerFunc(benchHandler))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	client := &nethttp.Client{Transport: &nethttp.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: pool},
		ForceAttemptHTTP2: true,
	}}
	benchStdlib(b, client, srv.URL)
}
