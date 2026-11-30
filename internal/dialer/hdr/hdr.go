// Package hdr maps the HTTP model to and from the header fields that HTTP/2
// and HTTP/3 put on the wire.
package hdr

import (
	"errors"
	nhttp "net/http"
	"strconv"
	"strings"

	"github.com/sukoshi-lab/go-http/internal/http"
)

// WriteRequestFields enumerates the request header fields in wire order,
// pseudo-header fields first.
func WriteRequestFields(req *http.PreparedRequest, hasBody bool, f func(k, v string)) {
	f(":method", req.Method)
	f(":authority", req.HeaderHost)
	if req.Method != "CONNECT" {
		f(":scheme", req.U.Scheme)
		f(":path", req.U.RequestURI())
	}
	for k, v := range req.Header {
		for _, v := range v {
			f(k, v)
		}
	}
	if hasBody && req.ContentLength != -1 {
		f("content-length", strconv.FormatInt(req.ContentLength, 10))
	}
}

// ReadResponseField applies one response header field to resp.
func ReadResponseField(name, value string, resp *http.Response) error {
	if strings.HasPrefix(name, ":") {
		if name != ":status" {
			return errors.New("invalid response header")
		}
		code, err := strconv.Atoi(value)
		if err != nil {
			return err
		}
		resp.StatusCode = code
		resp.Status = value + " " + nhttp.StatusText(code)
		return nil
	}
	resp.Header.Add(name, value)
	return nil
}
