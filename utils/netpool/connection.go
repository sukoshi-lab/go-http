package netpool

import (
	"context"
	"errors"
	"time"
)

// state is a pooled connection; each exchange on it holds a lease.
type state struct {
	conn     Conn
	p        *Pool
	active   int  // leases not yet released, guarded by p.mu
	retired  bool // not leased again, guarded by p.mu
	queued   bool // in p.idleTicket, guarded by p.mu
	LastIdle time.Time
}

// lease asks c, just taken off idleTicket, for a session and queues c again
// so that a multiplexed connection stays shared. A connection that refuses
// while busy stays off the queue until a lease on it is released; dead
// reports one that refuses while it has no lease out, or that idled past
// maxIdleDuration, for the caller to close. p.mu must be held.
func (c *state) lease(ctx context.Context) (sess Session, dead bool) {
	c.queued = false
	if c.retired {
		return nil, false
	}
	if c.active == 0 && c.p.maxIdleDuration != 0 && time.Since(c.LastIdle) > c.p.maxIdleDuration {
		c.retired = true
		return nil, true
	}
	sess, err := c.conn.Session(ctx, &lease{s: c})
	if err != nil {
		c.retired = c.active == 0
		return nil, c.retired
	}
	c.active++
	c.enqueue()
	return sess, false
}

// enqueue queues c unless it is queued already, and reports whether c is
// queued; a full idleTicket means the idle limit is reached. p.mu must be held.
func (c *state) enqueue() bool {
	if !c.queued {
		select {
		case c.p.idleTicket <- c:
			c.queued = true
		default:
		}
	}
	return c.queued
}

func (c *state) Close() error {
	err := c.conn.Close()
	if c.p.connTicket != nil {
		<-c.p.connTicket
	}
	return err
}

type lease struct {
	s        *state
	released bool // guarded by s.p.mu
}

// Release ends the lease. close retires the connection: it is not leased
// again and closes once its last lease is released.
func (l *lease) Release(close bool) (reused bool, err error) {
	c, p := l.s, l.s.p
	p.mu.Lock()
	if l.released {
		p.mu.Unlock()
		return false, errors.New("called Release on released lease")
	}
	l.released = true
	c.active--
	if close {
		c.retired = true
	}
	if !c.retired {
		if c.active == 0 {
			c.LastIdle = time.Now()
		}
		// a multiplexed connection that refused while busy takes leases again
		c.retired = !c.enqueue() && c.active == 0
	}
	drop := c.retired && c.active == 0
	p.mu.Unlock()
	if drop {
		return false, c.Close()
	}
	return true, nil
}
