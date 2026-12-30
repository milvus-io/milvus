package replica

import (
	"context"
	"io"
	"sync"
	"time"
)

// WriterClock tracks one watch connection. Reset never changes the scanner prefix.
type WriterClock struct {
	mu                   sync.RWMutex
	term                 int64
	persisted, confirmed uint64
	changed              chan struct{}
}

func (c *WriterClock) Observe(term int64, persisted, confirmed uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if term < c.term {
		return
	}
	if term == c.term {
		persisted = max(c.persisted, persisted)
		confirmed = max(c.confirmed, confirmed)
	}
	c.setLocked(term, persisted, confirmed)
}

func (c *WriterClock) Reset(term int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if term >= c.term {
		c.setLocked(term, 0, 0)
	}
}

func (c *WriterClock) setLocked(term int64, persisted, confirmed uint64) {
	c.term, c.persisted, c.confirmed = term, persisted, confirmed
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}

func (c *WriterClock) covers(through, target uint64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.confirmed >= target && through >= c.persisted
}

// WaitCovered samples progress and its wakeup together under each lock, never
// nesting them. Volatile confirmations bypass WAL fencing, so an old writer
// can cover a new term's target until the watch disconnects or switches terms.
func (c *WriterClock) WaitCovered(ctx context.Context, waitDeadline time.Time, b *Buffer, target uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.closedAtomic.Load() {
		return io.EOF
	}
	through := b.throughAtomic.Load()
	if through >= target || c.covers(through, target) {
		return nil
	}

	var timeout <-chan time.Time
	if !waitDeadline.IsZero() {
		remaining := time.Until(waitDeadline)
		if remaining <= 0 {
			through, _, closed := b.Progress()
			if closed {
				return io.EOF
			}
			if through >= target || c.covers(through, target) {
				return nil
			}
			return context.DeadlineExceeded
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		timeout = timer.C
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		through, bufferChanged, closed := b.Progress()
		if closed {
			return io.EOF
		}
		if through >= target {
			return nil
		}
		c.mu.Lock()
		covered := c.confirmed >= target && through >= c.persisted
		if !covered && c.changed == nil {
			c.changed = make(chan struct{})
		}
		clockChanged := c.changed
		c.mu.Unlock()
		if covered {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout:
			if err := ctx.Err(); err != nil {
				return err
			}
			return context.DeadlineExceeded
		case <-bufferChanged:
		case <-clockChanged:
		}
	}
}
