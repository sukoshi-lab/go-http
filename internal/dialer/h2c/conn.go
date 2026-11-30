// Package h2c implements the HTTP/2 connection.
package h2c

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

func NewConn(c net.Conn) *Conn { return &Conn{Conn: c} }

func (c *Conn) Setup(context.Context) error { return nil }

func (c *Conn) Session(context.Context, netpool.Session) (netpool.Session, error) {
	return c, nil
}

func (c *Conn) Do(context.Context, *http.PreparedRequest, *http.Response) error {
	return errors.New("h2c: not implemented")
}

func (c *Conn) Release(bool) (bool, error) { return false, nil }
