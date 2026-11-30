package hdr

import (
	"testing"

	"github.com/sukoshi-lab/go-http/internal/http"
)

func TestWriteRequestFields(t *testing.T) {
	req, err := (&http.Request{
		Method: "GET",
		URL:    "https://example.com/path?q=1",
		Header: http.Header{
			"Connection":        {"close"},
			"Keep-Alive":        {"timeout=5"},
			"Transfer-Encoding": {"chunked"},
			"Upgrade":           {"h2c"},
			"Proxy-Connection":  {"keep-alive"},
			"TE":                {"trailers, deflate"},
			"X-Test":            {"v"},
		},
	}).Prepare()
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]string{}
	var order []string
	WriteRequestFields(req, false, func(k, v string) {
		order = append(order, k)
		fields[k] = v
	})

	want := map[string]string{
		":method":    "GET",
		":authority": "example.com",
		":scheme":    "https",
		":path":      "/path?q=1",
		"TE":         "trailers",
		"x-test":     "v",
	}
	for k, v := range want {
		if fields[k] != v {
			t.Errorf("field %q = %q, want %q", k, fields[k], v)
		}
	}
	for _, k := range []string{"connection", "keep-alive", "transfer-encoding", "upgrade", "proxy-connection"} {
		if _, ok := fields[k]; ok {
			t.Errorf("connection-specific field %q was sent", k)
		}
	}
	for i, k := range order[:4] {
		if k[0] != ':' {
			t.Fatalf("pseudo-header %d is %q", i, k)
		}
	}
}

func TestResponseHeader(t *testing.T) {
	cases := []struct {
		name    string
		fields  [][2]string
		wantErr bool
	}{
		{"ok", [][2]string{{":status", "200"}, {"content-length", "2"}}, false},
		{"missing status", [][2]string{{"x-a", "b"}}, true},
		{"duplicate status", [][2]string{{":status", "200"}, {":status", "200"}}, true},
		{"pseudo after regular", [][2]string{{"x-a", "b"}, {":status", "200"}}, true},
		{"uppercase name", [][2]string{{":status", "200"}, {"X-A", "b"}}, true},
		{"connection field", [][2]string{{":status", "200"}, {"connection", "close"}}, true},
		{"invalid value", [][2]string{{":status", "200"}, {"x-a", "a\rb"}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Header: http.Header{}, ContentLength: -1}
			var dec ResponseHeader
			var err error
			for _, f := range tc.fields {
				if err = dec.Field(f[0], f[1], resp); err != nil {
					break
				}
			}
			if err == nil {
				err = dec.Done()
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
