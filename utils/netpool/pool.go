package netpool

import (
	"context"
	"sync"
	"time"
)

type Conn interface {
	Setup(context.Context) error
	// Session leases the connection for one exchange, or fails if the
	// connection cannot take another one now.
	Session(context.Context, Session) (Session, error)
	Close() error // called by netpool
}

type Session interface {
	Release(close bool) (reused bool, err error)
}

type Pool struct {
	mu              sync.Mutex // guards the fields of state
	connTicket      chan interface{}
	idleTicket      chan *state
	maxIdleDuration time.Duration
}

func NewPool(maxIdle, maxConn uint, maxIdleDuration time.Duration) (p *Pool) {
	p = &Pool{idleTicket: make(chan *state, maxIdle), maxIdleDuration: maxIdleDuration}
	if maxConn != 0 {
		p.connTicket = make(chan interface{}, maxConn)
	}
	return
}

// tryGetConn leases a queued connection, or takes a connTicket for a new one.
// Taking a connection off idleTicket and queueing it again happen under p.mu,
// so a multiplexed connection is never missed while it is being leased.
func (p *Pool) tryGetConn(ctx context.Context) (Session, bool) { // true for got session, false for need new connection
	p.mu.Lock()
	for {
		var c *state
		select {
		case c = <-p.idleTicket:
		default:
			if p.connTicket == nil {
				p.mu.Unlock()
				return nil, false
			}
			select {
			case p.connTicket <- nil:
				p.mu.Unlock()
				return nil, false
			default:
			}
			p.mu.Unlock()
			select {
			case c = <-p.idleTicket:
				p.mu.Lock()
			case p.connTicket <- nil:
				return nil, false
			}
		}
		sess, dead := c.lease(ctx)
		if sess != nil {
			p.mu.Unlock()
			return sess, true
		}
		if dead {
			p.mu.Unlock()
			c.Close()
			p.mu.Lock()
		}
	}
}

func (p *Pool) Connect(ctx context.Context, dial func(ctx context.Context) (Conn, error)) (Session, error) {
	if sess, ok := p.tryGetConn(ctx); ok {
		return sess, nil
	}
	c, err := dial(ctx)
	if err != nil {
		if p.connTicket != nil {
			<-p.connTicket
		}
		return nil, err
	}
	if err := c.Setup(ctx); err != nil {
		c.Close()
		if p.connTicket != nil {
			<-p.connTicket
		}
		return nil, err
	}
	s := &state{conn: c, p: p, active: 1}
	sess, err := c.Session(ctx, &lease{s: s})
	if err != nil {
		s.Close()
		return nil, err
	}
	p.mu.Lock()
	s.enqueue()
	p.mu.Unlock()
	return sess, nil
}
