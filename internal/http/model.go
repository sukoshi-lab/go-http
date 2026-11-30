package http

import (
	"context"
	"io"
	"net/http"
)

// Request is an object holding minimal information a request contains.
// it should not contain connection related information, such as
// proxies, context, response, connection info and "Close". it should
// be handled instead by [Dialer]s.
type Request struct {
	Method  string
	URL     string
	Body    interface{}
	Header  http.Header
	Trailer http.Header // sent after the body
}

type Response struct {
	Proto      string
	Status     string
	StatusCode int
	Header     http.Header

	ContentLength    int64
	TransferEncoding string
	Trailer          http.Header // received after the body

	Body io.ReadCloser
}

type Conn interface {
	Do(context.Context, *PreparedRequest, *Response) error
}
