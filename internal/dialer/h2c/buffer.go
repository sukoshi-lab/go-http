package h2c

import (
	"errors"
	"io"
	"sync"
)

// streamBuffer buffers DATA received for one stream. The frame read loop
// appends without blocking; the caller reads. The peer cannot send more than
// the advertised flow-control window, so the buffer stays bounded.
type streamBuffer struct {
	mu   sync.Mutex
	cond *sync.Cond
	buf  []byte
	err  error
	done bool
}

func newStreamBuffer() *streamBuffer {
	b := &streamBuffer{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *streamBuffer) Write(p []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done {
		return errors.New("h2c: stream buffer closed")
	}
	b.buf = append(b.buf, p...)
	b.cond.Signal()
	return nil
}

func (b *streamBuffer) CloseWithError(err error) {
	b.mu.Lock()
	b.err = err
	b.done = true
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *streamBuffer) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.buf) == 0 && !b.done {
		b.cond.Wait()
	}
	if len(b.buf) > 0 {
		n := copy(p, b.buf)
		b.buf = b.buf[n:]
		if len(b.buf) == 0 {
			b.buf = nil
		}
		return n, nil
	}
	if b.err != nil {
		return 0, b.err
	}
	return 0, io.EOF
}
