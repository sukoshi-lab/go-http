// Package http1 implements the HTTP/1.1 connection.
package http1

import (
	"context"
	"errors"
	"net"

	"github.com/sukoshi-lab/go-http/internal/http"
	"github.com/sukoshi-lab/go-http/utils/netpool"
)

type Conn struct {
	net.Conn
}

func (c *Conn) Setup(context.Context) error { return nil }

func (c *Conn) Session(context.Context, netpool.Session) (netpool.Session, error) {
	return c, nil
}

func (c *Conn) Do(context.Context, *http.PreparedRequest, *http.Response) error {
	return errors.New("http1: not implemented")
}

func (c *Conn) Release(bool) (bool, error) { return false, nil }
