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
		switch strings.ToLower(k) {
		case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade":
			// RFC 9113 Section 8.2.2 and RFC 9114 Section 4.1.2: connection-specific
			// header fields must not be sent over HTTP/2 or HTTP/3.
			continue
		case "te":
			// the only allowed value is "trailers"
			for _, tv := range v {
				for _, part := range strings.Split(tv, ",") {
					if strings.EqualFold(strings.TrimSpace(part), "trailers") {
						f(k, "trailers")
					}
				}
			}
			continue
		}
		// RFC 9113 Section 8.2.1: field names are lowercase in HTTP/2 and HTTP/3.
		for _, v := range v {
			f(strings.ToLower(k), v)
		}
	}
	if hasBody && req.ContentLength != -1 {
		f("content-length", strconv.FormatInt(req.ContentLength, 10))
	}
	if len(req.Trailer) > 0 {
		// announce the trailer fields (RFC 9110 Section 6.5.1)
		names := make([]string, 0, len(req.Trailer))
		for k := range req.Trailer {
			names = append(names, strings.ToLower(k))
		}
		f("trailer", strings.Join(names, ", "))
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
