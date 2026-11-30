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

// ValidField applies the minimal field validation of RFC 9113 Section 8.2.1
// and rejects the connection-specific fields of Section 8.2.2.
func ValidField(name, value string) error {
	if name == "" {
		return errors.New("hdr: empty field name")
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c <= 0x20 || c >= 0x7f || (c >= 'A' && c <= 'Z') || c == ':' {
			return errors.New("hdr: invalid field name")
		}
	}
	switch name {
	case "connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade":
		return errors.New("hdr: connection-specific field")
	}
	if len(value) > 0 {
		if value[0] == ' ' || value[0] == '\t' || value[len(value)-1] == ' ' || value[len(value)-1] == '\t' {
			return errors.New("hdr: invalid field value")
		}
	}
	for i := 0; i < len(value); i++ {
		if value[i] == 0 || value[i] == '\n' || value[i] == '\r' {
			return errors.New("hdr: invalid field value")
		}
	}
	return nil
}

// ResponseHeader validates one response field block (RFC 9113 Sections 8.3 and
// 8.3.2) and applies it to resp.
type ResponseHeader struct {
	status  bool
	regular bool
}

func (h *ResponseHeader) Field(name, value string, resp *http.Response) error {
	if name == "" {
		return errors.New("hdr: empty field name")
	}
	if name[0] == ':' {
		if name != ":status" {
			return errors.New("hdr: invalid response pseudo-header")
		}
		if h.status {
			return errors.New("hdr: duplicate :status")
		}
		if h.regular {
			return errors.New("hdr: pseudo-header after regular field")
		}
		code, err := strconv.Atoi(value)
		if err != nil {
			return errors.New("hdr: invalid :status")
		}
		h.status = true
		resp.StatusCode = code
		resp.Status = value + " " + nhttp.StatusText(code)
		return nil
	}
	h.regular = true
	if err := ValidField(name, value); err != nil {
		return err
	}
	if name == "content-length" {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return errors.New("invalid content-length response header")
		}
		if resp.ContentLength != -1 && resp.ContentLength != n {
			return errors.New("conflicting content-length response header")
		}
		resp.ContentLength = n
	}
	resp.Header.Add(name, value)
	return nil
}

// Done reports whether the block carried the mandatory :status field.
func (h *ResponseHeader) Done() error {
	if !h.status {
		return errors.New("hdr: missing :status")
	}
	return nil
}
